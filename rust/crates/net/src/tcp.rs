use std::sync::Arc;

use async_trait::async_trait;
use rtdb_value::error::{Anomaly, Result};
use rustls::{ClientConfig, ServerConfig};
use rustls_pki_types::ServerName;
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use crate::{
    BoundListener, NetAddress, NetStream, Network, extract_proof_from_client,
    extract_proof_from_server, net_unavailable,
};

/// Real TCP transport running rustls mTLS when TLS configs are supplied.
#[derive(Clone, Copy, Debug, Default)]
pub struct TcpNetwork;

impl TcpNetwork {
    pub fn new() -> Self {
        Self
    }
}

struct TcpBoundListener {
    listener: TcpListener,
    local: NetAddress,
    acceptor: Option<TlsAcceptor>,
}

#[async_trait]
impl BoundListener for TcpBoundListener {
    fn local_addr(&self) -> NetAddress {
        self.local.clone()
    }

    async fn accept(&mut self) -> Result<NetStream> {
        let (stream, peer) = self
            .listener
            .accept()
            .await
            .map_err(|err| net_unavailable("rtdb.net/accept-failed", err.to_string()))?;
        let _ = stream.set_nodelay(true);
        match &self.acceptor {
            None => Ok(NetStream::plain_tcp(stream, peer)),
            Some(acceptor) => {
                let tls = acceptor
                    .accept(stream)
                    .await
                    .map_err(|err| net_unavailable("rtdb.net/tls-accept-failed", err.to_string()))?;
                let (proof, sni, alpn) = extract_proof_from_server(tls.get_ref().1)?;
                Ok(NetStream::new(tls, NetAddress::Tcp(peer), proof, sni, alpn, true))
            }
        }
    }
}

#[async_trait]
impl Network for TcpNetwork {
    async fn bind(
        &self,
        addr: NetAddress,
        tls: Option<Arc<ServerConfig>>,
    ) -> Result<Box<dyn BoundListener>> {
        let socket_addr = addr.as_tcp().ok_or_else(|| {
            Anomaly::incorrect(
                "rtdb.net/address-kind",
                format!("TcpNetwork cannot bind non-TCP address {addr}"),
            )
        })?;
        let listener = TcpListener::bind(socket_addr)
            .await
            .map_err(|err| net_unavailable("rtdb.net/bind-failed", err.to_string()))?;
        let local = listener
            .local_addr()
            .map_err(|err| net_unavailable("rtdb.net/bind-failed", err.to_string()))?;
        Ok(Box::new(TcpBoundListener {
            listener,
            local: NetAddress::Tcp(local),
            acceptor: tls.map(TlsAcceptor::from),
        }))
    }

    async fn dial(
        &self,
        addr: &NetAddress,
        server_name: Option<ServerName<'static>>,
        tls: Option<Arc<ClientConfig>>,
    ) -> Result<NetStream> {
        let socket_addr = addr.as_tcp().ok_or_else(|| {
            Anomaly::incorrect(
                "rtdb.net/address-kind",
                format!("TcpNetwork cannot dial non-TCP address {addr}"),
            )
        })?;
        let stream = TcpStream::connect(socket_addr)
            .await
            .map_err(|err| net_unavailable("rtdb.net/dial-failed", err.to_string()))?;
        let _ = stream.set_nodelay(true);
        match tls {
            None => Ok(NetStream::plain_tcp(stream, socket_addr)),
            Some(config) => {
                let name = server_name.ok_or_else(|| {
                    Anomaly::incorrect(
                        "rtdb.net/missing-server-name",
                        "TLS dial requires a server name",
                    )
                })?;
                let connector = TlsConnector::from(config);
                let tls_stream = connector
                    .connect(name, stream)
                    .await
                    .map_err(|err| net_unavailable("rtdb.net/tls-dial-failed", err.to_string()))?;
                let (proof, alpn) = extract_proof_from_client(tls_stream.get_ref().1)?;
                Ok(NetStream::new(
                    tls_stream,
                    NetAddress::Tcp(socket_addr),
                    proof,
                    None,
                    alpn,
                    true,
                ))
            }
        }
    }
}
