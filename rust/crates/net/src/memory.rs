use std::{
    collections::HashMap,
    time::Duration,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use async_trait::async_trait;
use parking_lot::Mutex;
use logkeeper_contract::effects::Monotonic;
use rtdb_value::error::{Anomaly, Result};
use tokio::{io::DuplexStream, sync::mpsc};

use crate::{BoundListener, NetAddress, NetStream, Network};

const DUPLEX_CAPACITY_BYTES: usize = 64 * 1024;

struct Incoming {
    stream: DuplexStream,
    peer: NetAddress,
}

struct Switchboard {
    listeners: Mutex<HashMap<String, mpsc::UnboundedSender<Incoming>>>,
    next_ephemeral: AtomicU64,
    next_client: AtomicU64,
    monotonic: Arc<dyn Monotonic>,
}

/// Shared in-memory network switchboard connecting duplex streams.
///
/// Ordinary, always-compiled item beside [`Network`] with no fault hook (Pass O §3.2, N5).
#[derive(Clone)]
pub struct MemoryNetwork {
    board: Arc<Switchboard>,
}

impl MemoryNetwork {
    pub fn new(monotonic: Arc<dyn Monotonic>) -> Self {
        Self {
            board: Arc::new(Switchboard {
                listeners: Mutex::new(HashMap::new()),
                next_ephemeral: AtomicU64::new(1),
                next_client: AtomicU64::new(1),
                monotonic,
            }),
        }
    }


}

struct MemoryBoundListener {
    board: Arc<Switchboard>,
    name: String,
    incoming: mpsc::UnboundedReceiver<Incoming>,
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
        if rtdb_effects::buggify!("net::delay_accept") {
            rtdb_effects::yield_now().await;
        }
        let incoming = self.incoming.recv().await.ok_or_else(|| {
            Anomaly::from_code(crate::errors::LISTENER_CLOSED, "Memory listener is closed")
        })?;
        Ok(NetStream::plain(incoming.stream, incoming.peer, self.board.monotonic.clone()))
    }
}

#[async_trait]
impl Network for MemoryNetwork {
    fn monotonic(&self) -> &Arc<dyn Monotonic> {
        &self.board.monotonic
    }

    async fn bind(&self, addr: NetAddress) -> Result<Box<dyn BoundListener>> {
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
                return Err(Anomaly::from_code(crate::errors::ADDRESS_IN_USE, format!("Memory address mem://{name} is already bound")));
            }
            listeners.insert(name.clone(), tx);
        }
        Ok(Box::new(MemoryBoundListener {
            board: Arc::clone(&self.board),
            name,
            incoming: rx,
        }))
    }

    async fn dial(&self, addr: &NetAddress, within: Duration) -> Result<NetStream> {
        if within.is_zero() || rtdb_effects::buggify!("net::memory_dial_timeout") {
            return Err(Anomaly::from_code(crate::errors::DIAL_FAILED, format!("Dial to {addr} timed out")));
        }
        let name = match addr {
            NetAddress::Memory(name) => name.clone(),
            NetAddress::Tcp(socket) => socket.to_string(),
        };
        let tx = self.board.listeners.lock().get(&name).cloned().ok_or_else(|| {
            Anomaly::from_code(crate::errors::CONNECTION_REFUSED, format!("No memory listener bound at {addr}"))
        })?;
        let capacity = if rtdb_effects::buggify!("net::tight_duplex_window") { 256 } else { DUPLEX_CAPACITY_BYTES };
        let (client_stream, server_stream) = tokio::io::duplex(capacity);
        let client_id = self.board.next_client.fetch_add(1, Ordering::Relaxed);
        let peer = NetAddress::Memory(format!("client-{client_id}"));
        if rtdb_effects::buggify!("net::delay_dial_delivery") {
            rtdb_effects::yield_now().await;
        }
        tx.send(Incoming {
            stream: server_stream,
            peer,
        })
        .map_err(|_| {
            Anomaly::from_code(crate::errors::CONNECTION_REFUSED, format!("Memory listener at {addr} has closed"))
        })?;
        Ok(NetStream::plain(client_stream, addr.clone(), self.board.monotonic.clone()))
    }

    async fn resolve(&self, host: &str, port: u16, within: Duration) -> Result<Vec<NetAddress>> {
        if !within.is_zero() {
            let name = format!("{host}:{port}");
            let listeners = self.board.listeners.lock();
            if listeners.contains_key(&name) {
                return Ok(vec![NetAddress::memory(name)]);
            }
        }
        Err(Anomaly::from_code(crate::errors::RESOLVE_FAILED, format!("No memory address for {host}:{port}")))
    }
}
