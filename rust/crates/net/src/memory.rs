use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_effects::WallClock;
use rtdb_value::error::{Anomaly, Result};
use rustls::{ClientConfig, ServerConfig};
use rustls_pki_types::ServerName;
use tokio::{
    io::DuplexStream,
    sync::mpsc,
};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use crate::{
    BoundListener, NetAddress, NetStream, Network, extract_proof_from_client,
    extract_proof_from_server, net_unavailable,
};

const DUPLEX_CAPACITY_BYTES: usize = 64 * 1024;

struct Incoming {
    stream: DuplexStream,
    peer: NetAddress,
}

struct Switchboard {
    listeners: Mutex<HashMap<String, mpsc::UnboundedSender<Incoming>>>,
    next_ephemeral: AtomicU64,
    next_client: AtomicU64,
    wall: Arc<dyn WallClock>,
}

/// Shared in-memory network switchboard running the exact same rustls mTLS over duplex streams.
///
/// Ordinary, always-compiled item beside [`Network`] with no fault hook (Pass O §3.2, N5).
#[derive(Clone)]
pub struct MemoryNetwork {
    board: Arc<Switchboard>,
}

impl MemoryNetwork {
    pub fn new(wall: Arc<dyn WallClock>) -> Self {
        Self {
            board: Arc::new(Switchboard {
                listeners: Mutex::new(HashMap::new()),
                next_ephemeral: AtomicU64::new(1),
                next_client: AtomicU64::new(1),
                wall,
            }),
        }
    }

    pub fn wall(&self) -> &Arc<dyn WallClock> {
        &self.board.wall
    }
}

struct MemoryBoundListener {
    board: Arc<Switchboard>,
    name: String,
    incoming: mpsc::UnboundedReceiver<Incoming>,
    acceptor: Option<TlsAcceptor>,
}

impl Drop for MemoryBoundListener {
    fn drop(&mut self) {
        self.board.listeners.lock().remove(&self.name);
    }
}

#[async_trait]
impl BoundListener for MemoryBoundListener {
    fn local_addr(&self) -> NetAddress {
        NetAddress::Memory(self.name.clone())
    }

    async fn accept(&mut self) -> Result<NetStream> {
        let incoming = self.incoming.recv().await.ok_or_else(|| {
            net_unavailable("rtdb.net/listener-closed", "Memory listener is closed")
        })?;
        match &self.acceptor {
            None => Ok(NetStream::plain_memory(incoming.stream, incoming.peer)),
            Some(acceptor) => {
                let tls = acceptor
                    .accept(incoming.stream)
                    .await
                    .map_err(|err| net_unavailable("rtdb.net/tls-accept-failed", err.to_string()))?;
                let (proof, sni, alpn) = extract_proof_from_server(tls.get_ref().1)?;
                Ok(NetStream::new(tls, incoming.peer, proof, sni, alpn, true))
            }
        }
    }
}

#[async_trait]
impl Network for MemoryNetwork {
    async fn bind(
        &self,
        addr: NetAddress,
        tls: Option<Arc<ServerConfig>>,
    ) -> Result<Box<dyn BoundListener>> {
        let raw_name = match addr {
            NetAddress::Memory(name) => name,
            NetAddress::Tcp(socket) => socket.to_string(),
        };
        let name = if raw_name.is_empty() || raw_name.ends_with(":0") {
            let seq = self.board.next_ephemeral.fetch_add(1, Ordering::Relaxed);
            format!("ephemeral-{seq}")
        } else {
            raw_name
        };
        let (tx, rx) = mpsc::unbounded_channel();
        {
            let mut listeners = self.board.listeners.lock();
            if listeners.contains_key(&name) {
                return Err(net_unavailable(
                    "rtdb.net/address-in-use",
                    format!("Memory address mem://{name} is already bound"),
                ));
            }
            listeners.insert(name.clone(), tx);
        }
        Ok(Box::new(MemoryBoundListener {
            board: Arc::clone(&self.board),
            name,
            incoming: rx,
            acceptor: tls.map(TlsAcceptor::from),
        }))
    }

    async fn dial(
        &self,
        addr: &NetAddress,
        server_name: Option<ServerName<'static>>,
        tls: Option<Arc<ClientConfig>>,
    ) -> Result<NetStream> {
        let name = match addr {
            NetAddress::Memory(name) => name.clone(),
            NetAddress::Tcp(socket) => socket.to_string(),
        };
        let tx = self.board.listeners.lock().get(&name).cloned().ok_or_else(|| {
            net_unavailable(
                "rtdb.net/connection-refused",
                format!("No memory listener bound at {addr}"),
            )
        })?;
        let (client_stream, server_stream) = tokio::io::duplex(DUPLEX_CAPACITY_BYTES);
        let client_id = self.board.next_client.fetch_add(1, Ordering::Relaxed);
        let peer = NetAddress::Memory(format!("client-{client_id}"));
        tx.send(Incoming {
            stream: server_stream,
            peer,
        })
        .map_err(|_| {
            net_unavailable(
                "rtdb.net/connection-refused",
                format!("Memory listener at {addr} has closed"),
            )
        })?;
        match tls {
            None => Ok(NetStream::plain_memory(client_stream, addr.clone())),
            Some(config) => {
                let server = server_name.ok_or_else(|| {
                    Anomaly::incorrect(
                        "rtdb.net/missing-server-name",
                        "TLS dial requires a server name",
                    )
                })?;
                let connector = TlsConnector::from(config);
                let tls_stream = connector
                    .connect(server, client_stream)
                    .await
                    .map_err(|err| net_unavailable("rtdb.net/tls-dial-failed", err.to_string()))?;
                let (proof, alpn) = extract_proof_from_client(tls_stream.get_ref().1)?;
                Ok(NetStream::new(tls_stream, addr.clone(), proof, None, alpn, true))
            }
        }
    }
}
