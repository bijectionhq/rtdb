//! The edge's client listeners and the pool node's request-aware seat routing.
//! Pgwire splices TLS to a pool node, and the HTTP/2 listener admits requests on a cell-wide session.

use std::{collections::BTreeMap, future::Future};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use rtdb_net::{Acceptance, BoundListener, NetStream, Network, dial_name, timeout};
use rtdb_net::listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening};
use rtdb_value::{cell::Cell, coord::DatabaseId, error::{Anomaly, Result}};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use rtdb_cell::{head_access::SeatView, routing::{Candidate, CellRouter, seats::{SeatReply, SeatRoute}}};


/// The port a node accepts client TLS on (`front`), on the host its member record advertises.
pub const NODE_CLIENT_PORT: u16 = 6432;

/// TLS records carry at most 2^14 plaintext bytes; a ClientHello split over a few records still fits this.
pub const MAXIMUM_HELLO_BYTES: usize = 4 * (5 + (1 << 14));

const HANDSHAKE_RECORD: u8 = 22;
const CLIENT_HELLO: u8 = 1;
const SERVER_NAME_EXTENSION: u16 = 0;
const ALPN_EXTENSION: u16 = 16;
const HOST_NAME: u8 = 0;

#[derive(Clone)]
pub struct IngressOptions {
    /// Candidates offered the connection before the client is closed (O5: `k = 3`).
    pub k: usize,
    /// How long a client may take to send its whole ClientHello.
    pub hello_within: Duration,
    /// How long a node may take to answer the ClientHello.
    pub node_within: Duration,
    /// How long established splices may finish after the listener stops.
    pub shutdown_grace: Duration,
    pub maximum_connections: usize,
    /// Bounds spliced pgwire connections that name the same pool.
    pub maximum_connections_per_pool: usize,
    /// How long the edge reuses a pool’s ranked candidates.
    pub route_ttl: Duration,
    /// The port of every node's client listener.
    pub node_client_port: u16,
}

impl Default for IngressOptions {
    fn default() -> Self {
        Self {
            k: 3,
            hello_within: Duration::from_secs(10),
            node_within: Duration::from_secs(10),
            shutdown_grace: Duration::ZERO,
            maximum_connections: 4096,
            maximum_connections_per_pool: 4096,
            route_ttl: Duration::from_secs(2),
            node_client_port: NODE_CLIENT_PORT,
        }
    }
}

pub struct Ingress {
    router: CellRouter,
    seats: SeatView,
}

impl Ingress {
    pub fn new(router: CellRouter, seats: SeatView) -> Self {
        Self { router, seats }
    }

    /// Forwards an admitted request using its resolved pool and database and the cell of its logical anchor place
    /// ([`rtdb_value::id::Place::anchor_cell`]).
    /// The forward operation authenticates the selected member and preserves the request's authorization.
    pub async fn forward_by_hint<T, F, Sent>(&self, pool: &str, database: DatabaseId, cell: Cell, forward: F) -> Result<SeatReply<T>>
    where
        F: FnMut(SeatRoute) -> Sent,
        Sent: Future<Output = Result<SeatReply<T>>>,
    {
        self.router.forward_by_hint(&self.seats, pool, database, cell, forward).await
    }
}

pub struct Splice {
    network: Arc<dyn Network>,
    router: Arc<CellRouter>,
    options: IngressOptions,
    connections: Arc<Semaphore>,
    per_pool: Mutex<BTreeMap<String, usize>>,
}

impl Splice {
    pub fn new(network: Arc<dyn Network>, router: Arc<CellRouter>, options: IngressOptions) -> Result<Arc<Self>> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&options.maximum_connections) || options.maximum_connections_per_pool == 0 || options.k == 0 {
            return Err(Anomaly::from_code(crate::errors::INGRESS_LIMITS, "Ingress connection limits and k must be positive"));
        }
        Ok(Arc::new(Self {
            network, router,
            connections: Arc::new(Semaphore::new(options.maximum_connections)), per_pool: Mutex::default(),
            options,
        }))
    }

    async fn splice(self: &Arc<Self>, mut client: NetStream) -> Result<()> {
        let (hello, server_name, pgwire) = timeout(self.network.monotonic().as_ref(), self.options.hello_within, read_client_hello(&mut client)).await
            .ok_or_else(hello_timeout)??;
        if !pgwire {
            return Err(Anomaly::from_code(crate::errors::FRONT_REFUSED, "The pgwire splice requires the postgresql ALPN alone"));
        }
        let pool = server_name.as_deref().and_then(sni_pool)
            .ok_or_else(|| Anomaly::from_code(crate::errors::SNI, "The client must name the pool by SNI"))?;
        let _connection = self.admit_pool(&pool)
            .ok_or_else(|| Anomaly::overloaded(rtdb_value::error::Overload::Connections, "This pool has reached its connection limit"))?;
        let key = client.peer_addr().to_string();
        let candidates = self.router.ranked_members(&pool, &key);
        let Some((mut node, first)) = self.offer(candidates, &hello).await? else {
            return Err(Anomaly::from_code(crate::errors::NO_NODE, format!("No node serves pool {pool} now")));
        };
        client.write_all(&first).await.map_err(io)?;
        tokio::io::copy_bidirectional(&mut client, &mut node).await.map_err(io)?;
        Ok(())
    }

    async fn offer(&self, candidates: impl Iterator<Item = Candidate>, hello: &[u8]) -> Result<Option<(NetStream, Vec<u8>)>> {
        for candidate in candidates.take(self.options.k) {
            let Some(addr) = client_address(candidate.record.addr(), self.options.node_client_port) else { continue };
            match self.offer_to(&addr, hello).await {
                Ok(Some(answered)) => return Ok(Some(answered)),
                Err(error) if error.is(&rtdb_net::errors::MEMBER_IPV4.kind) => return Err(error),
                Ok(None) | Err(_) => {}
            }
        }
        Ok(None)
    }

    /// Sends the client's first flight to `addr` and waits for the node's first bytes. Closing first is a refusal.
    async fn offer_to(&self, addr: &str, hello: &[u8]) -> Result<Option<(NetStream, Vec<u8>)>> {
        let attempt = async {
            let mut node = dial_name(self.network.as_ref(), addr, self.options.node_within).await?;
            node.write_all(hello).await.map_err(io)?;
            let mut first = vec![0; 1 << 14];
            let read = node.read(&mut first).await.map_err(io)?;
            Ok((read > 0).then(|| {
                first.truncate(read);
                (node, first)
            }))
        };
        timeout(self.network.monotonic().as_ref(), self.options.node_within, attempt).await.unwrap_or(Ok(None))
    }

    fn admit_pool(self: &Arc<Self>, name: &str) -> Option<PoolConnection> {
        let mut counts = self.per_pool.lock();
        let count = counts.entry(name.to_owned()).or_default();
        if *count >= self.options.maximum_connections_per_pool { return None; }
        *count += 1;
        Some(PoolConnection { splice: Arc::clone(self), name: name.to_owned() })
    }

    /// Use the same ingress connection budget for TLS-terminating HTTP/2 and for spliced pgwire.
    pub fn http2_listener(
        &self, listener: Box<dyn BoundListener>, mut tls: rustls::ServerConfig, cancellation: CancellationToken,
    ) -> Listening {
        let protocols = vec![crate::front::FLIGHT_ALPN.to_vec()];
        tls.alpn_protocols = protocols.clone();
        Listening::new(
            listener,
            ListenerMode::Tls { acceptance: Acceptance::Tls(Arc::new(tls)), alpn_protocols: protocols },
            AcceptConfig { handshake_timeout: self.options.hello_within, max_connections: self.options.maximum_connections, ..Default::default() },
            Arc::new(AcceptMetrics::default()),
            self.network.monotonic().clone(),
            cancellation,
        ).with_permits(self.connections.clone()).with_shutdown_grace(self.options.shutdown_grace)
    }
}

struct PoolConnection { splice: Arc<Splice>, name: String }

impl Drop for PoolConnection {
    fn drop(&mut self) {
        let mut counts = self.splice.per_pool.lock();
        if let Some(count) = counts.get_mut(&self.name) {
            *count -= 1;
            if *count == 0 { counts.remove(&self.name); }
        }
    }
}

/// Splices pool-addressed pgwire connections until cancelled.
pub async fn serve(listener: Box<dyn BoundListener>, splice: Arc<Splice>, cancellation: CancellationToken) -> Result<()> {
    let listening = Listening::new(
        listener,
        ListenerMode::Plain,
        AcceptConfig { max_connections: splice.options.maximum_connections, ..Default::default() },
        Arc::new(AcceptMetrics::default()),
        splice.network.monotonic().clone(),
        cancellation,
    ).with_permits(splice.connections.clone()).with_shutdown_grace(splice.options.shutdown_grace);
    listening.run(move |client| {
        let splice = splice.clone();
        async move {
            if let Err(error) = splice.splice(client).await {
                tracing::debug!(target: "rtdb_multi::ingress", code = %error.code.name, "Edge connection ended");
            }
        }
    }, |_| async {}).await
}

/// The first DNS label of the pool hostname.
pub fn sni_pool(host: &str) -> Option<String> {
    let label = host.split('.').next()?.to_ascii_lowercase();
    rtdb_value::names::PoolName::try_from(label).ok().map(String::from)
}

/// `addr`'s host at the nodes' client port.
pub fn client_address(addr: &str, port: u16) -> Option<String> {
    if let Some(name) = addr.strip_prefix("mem://").filter(|name| !name.is_empty()) {
        return Some(format!("mem://{name}:{port}"));
    }
    let (host, _) = addr.rsplit_once(':')?;
    (!host.is_empty()).then(|| format!("{host}:{port}"))
}

/// What the bytes read so far say about the client's first flight.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Hello {
    /// The ClientHello is not complete yet.
    Partial,
    /// The whole ClientHello, its SNI host and whether only pgwire is offered.
    Complete { server_name: Option<String>, pgwire: bool },
}

/// Parses the TLS records in `bytes` as far as the ClientHello they carry, reassembling a handshake message split
/// across records. Anything that is not a TLS ClientHello is refused.
pub fn parse_client_hello(bytes: &[u8]) -> Result<Hello> {
    let mut handshake = Vec::new();
    let mut at = 0;
    while bytes.len() >= at + 5 {
        let header = &bytes[at..at + 5];
        if header[0] != HANDSHAKE_RECORD || header[1] != 3 { return Err(not_tls()); }
        let length = usize::from(u16::from_be_bytes([header[3], header[4]]));
        if length == 0 || length > 1 << 14 { return Err(not_tls()); }
        let Some(fragment) = bytes.get(at + 5..at + 5 + length) else { break };
        handshake.extend_from_slice(fragment);
        at += 5 + length;
        if handshake.len() < 4 { continue; }
        if handshake[0] != CLIENT_HELLO { return Err(not_tls()); }
        let message = usize::from(handshake[1]) << 16 | usize::from(handshake[2]) << 8 | usize::from(handshake[3]);
        if message + 4 > MAXIMUM_HELLO_BYTES { return Err(not_tls()); }
        if handshake.len() >= message + 4 {
            return hello_extensions(&handshake[4..4 + message]);
        }
    }
    if bytes.len() >= MAXIMUM_HELLO_BYTES { return Err(not_tls()); }
    Ok(Hello::Partial)
}

fn hello_extensions(body: &[u8]) -> Result<Hello> {
    let mut reader = Reader(body);
    reader.skip(2 + 32)?;
    let session = reader.u8()?;
    reader.skip(usize::from(session))?;
    let suites = reader.u16()?;
    reader.skip(usize::from(suites))?;
    let compression = reader.u8()?;
    reader.skip(usize::from(compression))?;
    if reader.0.is_empty() { return Ok(Hello::Complete { server_name: None, pgwire: false }); }
    let extensions = reader.u16()?;
    let mut extensions = Reader(reader.take(usize::from(extensions))?);
    let mut server_name = None;
    let mut pgwire = None;
    while !extensions.0.is_empty() {
        let kind = extensions.u16()?;
        let length = extensions.u16()?;
        let data = extensions.take(usize::from(length))?;
        match kind {
            SERVER_NAME_EXTENSION => server_name = sni_name(data)?,
            ALPN_EXTENSION => {
                if pgwire.is_some() { return Err(not_tls()); }
                let mut alpn = Reader(data);
                let length = alpn.u16()?;
                let mut names = Reader(alpn.take(usize::from(length))?);
                let first = names.u8()?;
                let pg = names.take(usize::from(first))? == crate::front::PGWIRE_ALPN;
                pgwire = Some(pg && names.0.is_empty() && alpn.0.is_empty());
            }
            _ => {}
        }
    }
    Ok(Hello::Complete { server_name, pgwire: pgwire.unwrap_or(false) })
}

fn sni_name(data: &[u8]) -> Result<Option<String>> {
    let mut list = Reader(data);
    let length = list.u16()?;
    let mut names = Reader(list.take(usize::from(length))?);
    while !names.0.is_empty() {
        let kind = names.u8()?;
        let length = names.u16()?;
        let name = names.take(usize::from(length))?;
        if kind == HOST_NAME {
            let name = std::str::from_utf8(name).ok()
                .filter(|name| !name.is_empty() && name.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'.'))
                .ok_or_else(not_tls)?;
            return Ok(Some(name.to_owned()));
        }
    }
    Ok(None)
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, length: usize) -> Result<&'a [u8]> {
        if self.0.len() < length { return Err(not_tls()); }
        let (taken, rest) = self.0.split_at(length);
        self.0 = rest;
        Ok(taken)
    }
    fn skip(&mut self, length: usize) -> Result<()> { self.take(length).map(|_| ()) }
    fn u8(&mut self) -> Result<u8> { Ok(self.take(1)?[0]) }
    fn u16(&mut self) -> Result<u16> { let bytes = self.take(2)?; Ok(u16::from_be_bytes([bytes[0], bytes[1]])) }
}

/// Reads the buffered ClientHello bytes for replay, its SNI host and whether only pgwire is offered.
pub async fn read_client_hello(client: &mut (impl AsyncRead + Unpin)) -> Result<(Vec<u8>, Option<String>, bool)> {
    let mut buffer = Vec::with_capacity(2048);
    let mut chunk = [0u8; 4096];
    loop {
        if let Hello::Complete { server_name, pgwire } = parse_client_hello(&buffer)? { return Ok((buffer, server_name, pgwire)); }
        let room = (MAXIMUM_HELLO_BYTES - buffer.len()).min(chunk.len());
        let read = client.read(&mut chunk[..room]).await.map_err(io)?;
        if read == 0 {
            return Err(Anomaly::from_code(crate::errors::INGRESS_IO, "The client closed before its ClientHello"));
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
}

fn not_tls() -> Anomaly { Anomaly::from_code(crate::errors::CLIENT_HELLO, "The client did not open with a TLS ClientHello") }
fn hello_timeout() -> Anomaly { Anomaly::from_code(crate::errors::HELLO_TIMEOUT, "The client did not send its ClientHello in time") }
fn io(error: std::io::Error) -> Anomaly { Anomaly::from_code(crate::errors::INGRESS_IO, error.to_string()) }

#[cfg(test)]
mod tests;
