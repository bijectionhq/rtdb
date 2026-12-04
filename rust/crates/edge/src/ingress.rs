//! The edge (IDEAL §9): a stateless layer-4 splice from a client to the node that serves the database its TLS SNI
//! names.
//!
//! The edge reads the client's TLS ClientHello without terminating it, takes the database name from the SNI's first
//! label, resolves it through the cached `route/<cell>/<name>`, `name/<pool>/<name>` and the bounded `rank` over
//! `member/<pool>/`, and opens TCP to the ranked node's client port. It replays the ClientHello bytes it buffered and
//! splices both ways. It holds no certificate, no client TLS key and no pgwire or Flight SQL state, and decides
//! nothing: the node terminates the client's TLS (`front`) and refuses a name it does not serve by closing before it
//! answers.
//!
//! A node that closes without sending a byte refused the connection, and the edge still holds every byte the client
//! sent, so it offers them to the next ranked candidate; after `k` refusals it forgets the route and closes the
//! client, which reconnects. Once a node has answered, the edge only copies bytes: when the database later moves, the
//! node ends the connection and the client reconnects through the edge (T9).
//!
//! pgwire clients connect with direct TLS (`sslnegotiation=direct`, ALPN `postgresql`); Flight SQL clients with ALPN
//! `h2`. A client that opens with pgwire's `SSLRequest` is closed, because answering it would mean speaking pgwire.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use rtdb_store::directory::{Cell, Registers};
use rtdb_types::{Anomaly, AnomalyCategory, OverloadCause, Result};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use rtdb_cell::edge::{Edge, Resolved};

pub const UNKNOWN_DATABASE: &str = "rtdb.multi/unknown-database";
pub const NO_NODE: &str = "rtdb.multi/no-node";

/// The port a node accepts client TLS on (`front`), on the host its member record advertises.
pub const NODE_CLIENT_PORT: u16 = 6432;

/// TLS records carry at most 2^14 plaintext bytes; a ClientHello split over a few records still fits this.
pub const MAXIMUM_HELLO_BYTES: usize = 4 * (5 + (1 << 14));

const HANDSHAKE_RECORD: u8 = 22;
const CLIENT_HELLO: u8 = 1;
const SERVER_NAME_EXTENSION: u16 = 0;
const HOST_NAME: u8 = 0;

#[derive(Clone)]
pub struct IngressOptions {
    /// Candidates offered the connection before the client is closed (O5: `k = 3`).
    pub k: usize,
    /// How long a client may take to send its whole ClientHello.
    pub hello_within: Duration,
    /// How long a node may take to answer the ClientHello: a parked database wakes inside it.
    pub node_within: Duration,
    /// How long established splices may finish after the listener stops.
    pub shutdown_grace: Duration,
    pub maximum_connections: usize,
    pub maximum_connections_per_database: usize,
    /// How long the edge reuses a route and a ranked ring: a stale one costs a refusal and a reconnect (T9).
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
            maximum_connections_per_database: 256,
            route_ttl: Duration::from_secs(2),
            node_client_port: NODE_CLIENT_PORT,
        }
    }
}

pub struct Ingress {
    edge: Edge,
    options: IngressOptions,
    connections: Arc<Semaphore>,
    per_database: Mutex<BTreeMap<String, usize>>,
}

impl Ingress {
    pub fn new(registers: Registers, cell: Cell, options: IngressOptions, clock: &'static dyn rtdb_types::HostClock) -> Result<Arc<Self>> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&options.maximum_connections) || options.maximum_connections_per_database == 0 || options.k == 0 {
            return Err(Anomaly::incorrect("rtdb.multi/ingress-limits", "Ingress connection limits and k must be positive"));
        }
        Ok(Arc::new(Self {
            edge: Edge::new(registers, cell, options.route_ttl, None, clock),
            connections: Arc::new(Semaphore::new(options.maximum_connections)), per_database: Mutex::default(),
            options,
        }))
    }

    /// The pool, database and ranked candidates `name` resolves to, from the cache within `route_ttl`.
    pub async fn resolve(&self, name: &str) -> Result<Resolved> {
        self.edge.resolve(name).await.map_err(|error| match error.category {
            AnomalyCategory::NotFound => unknown(name),
            _ => error,
        })
    }

    /// One client connection: read its ClientHello, resolve the name, and splice it onto the first candidate that
    /// answers.
    async fn splice(self: &Arc<Self>, mut client: TcpStream) -> Result<()> {
        let (hello, server_name) = tokio::time::timeout(self.options.hello_within, read_client_hello(&mut client)).await
            .map_err(|_| hello_timeout())??;
        let name = server_name.as_deref().and_then(sni_name)
            .ok_or_else(|| Anomaly::incorrect("rtdb.multi/sni", "The client must name the database by SNI"))?;
        let _connection = self.admit_database(&name)
            .ok_or_else(|| Anomaly::overloaded_with(OverloadCause::Connections, "This database has reached its connection limit"))?;
        let resolved = self.resolve(&name).await?;
        let Some((mut node, first)) = self.offer(&resolved, &hello).await else {
            self.edge.forget(&name);
            return Err(Anomaly::new(AnomalyCategory::Unavailable, NO_NODE, format!("No node serves {name} now")));
        };
        client.write_all(&first).await.map_err(io)?;
        tokio::io::copy_bidirectional(&mut client, &mut node).await.map_err(io)?;
        Ok(())
    }

    /// Offers `hello` to at most `k` ranked candidates, best first; the first that answers leads the cached ring.
    async fn offer(&self, resolved: &Resolved, hello: &[u8]) -> Option<(TcpStream, Vec<u8>)> {
        for candidate in resolved.candidates.iter().take(self.options.k) {
            let Some(addr) = client_address(&candidate.record.addr, self.options.node_client_port) else { continue };
            if let Some(answered) = self.offer_to(&addr, hello).await {
                self.edge.lead(&resolved.pool, resolved.db, candidate.key.node.as_str());
                return Some(answered);
            }
        }
        None
    }

    /// Sends the client's first flight to `addr` and waits for the node's first bytes. Closing first is a refusal.
    async fn offer_to(&self, addr: &str, hello: &[u8]) -> Option<(TcpStream, Vec<u8>)> {
        let attempt = async {
            let mut node = TcpStream::connect(addr).await.ok()?;
            let _ = node.set_nodelay(true);
            node.write_all(hello).await.ok()?;
            let mut first = vec![0; 1 << 14];
            let read = node.read(&mut first).await.ok()?;
            (read > 0).then(|| {
                first.truncate(read);
                (node, first)
            })
        };
        tokio::time::timeout(self.options.node_within, attempt).await.ok().flatten()
    }

    fn admit_database(self: &Arc<Self>, name: &str) -> Option<DatabaseConnection> {
        let mut counts = self.per_database.lock();
        let count = counts.entry(name.to_owned()).or_default();
        if *count >= self.options.maximum_connections_per_database { return None; }
        *count += 1;
        Some(DatabaseConnection { ingress: Arc::clone(self), name: name.to_owned() })
    }
}

struct DatabaseConnection { ingress: Arc<Ingress>, name: String }

impl Drop for DatabaseConnection {
    fn drop(&mut self) {
        let mut counts = self.ingress.per_database.lock();
        if let Some(count) = counts.get_mut(&self.name) {
            *count -= 1;
            if *count == 0 { counts.remove(&self.name); }
        }
    }
}

/// Serves clients on `listener` until cancelled. pgwire and Flight SQL listeners are served alike.
pub async fn serve(listener: TcpListener, ingress: Arc<Ingress>, cancellation: CancellationToken) -> Result<()> {
    let tasks = TaskTracker::new();
    let splices = CancellationToken::new();
    let _cancel_splices = splices.clone().drop_guard();
    loop {
        let (client, _) = tokio::select! {
            biased;
            _ = cancellation.cancelled() => break,
            accepted = listener.accept() => accepted.map_err(io)?,
        };
        let Ok(permit) = Arc::clone(&ingress.connections).try_acquire_owned() else { continue };
        let _ = client.set_nodelay(true);
        let cancellation = splices.child_token();
        let ingress = Arc::clone(&ingress);
        tasks.spawn(async move {
            let _permit = permit;
            if let Some(Err(error)) = cancellation.run_until_cancelled(ingress.splice(client)).await {
                tracing::debug!(target: "rtdb_multi::ingress", code = %error.code, "Edge connection ended");
            }
        });
    }
    drop(listener);
    tasks.close();
    if !ingress.options.shutdown_grace.is_zero() && tokio::time::timeout(ingress.options.shutdown_grace, tasks.wait()).await.is_ok() {
        return Ok(());
    }
    splices.cancel();
    tasks.wait().await;
    Ok(())
}

/// The database name an SNI host names: its first DNS label.
pub fn sni_name(host: &str) -> Option<String> {
    host.split('.').next().filter(|label| !label.is_empty()).map(str::to_ascii_lowercase)
}

/// `addr`'s host at the nodes' client port.
pub fn client_address(addr: &str, port: u16) -> Option<String> {
    let (host, _) = addr.rsplit_once(':')?;
    (!host.is_empty()).then(|| format!("{host}:{port}"))
}

/// What the bytes read so far say about the client's first flight.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Hello {
    /// The ClientHello is not complete yet.
    Partial,
    /// The whole ClientHello, and the host name its SNI carries, if any.
    Complete { server_name: Option<String> },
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
            return Ok(Hello::Complete { server_name: server_name(&handshake[4..4 + message])? });
        }
    }
    if bytes.len() >= MAXIMUM_HELLO_BYTES { return Err(not_tls()); }
    Ok(Hello::Partial)
}

/// The `host_name` of a ClientHello body's `server_name` extension (RFC 6066 §3).
fn server_name(body: &[u8]) -> Result<Option<String>> {
    let mut reader = Reader(body);
    reader.skip(2 + 32)?;
    let session = reader.u8()?;
    reader.skip(usize::from(session))?;
    let suites = reader.u16()?;
    reader.skip(usize::from(suites))?;
    let compression = reader.u8()?;
    reader.skip(usize::from(compression))?;
    if reader.0.is_empty() { return Ok(None); }
    let extensions = reader.u16()?;
    let mut extensions = Reader(reader.take(usize::from(extensions))?);
    while !extensions.0.is_empty() {
        let kind = extensions.u16()?;
        let length = extensions.u16()?;
        let data = extensions.take(usize::from(length))?;
        if kind != SERVER_NAME_EXTENSION { continue; }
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
        return Ok(None);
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

/// Reads until the buffered bytes hold a whole ClientHello: every byte read, to replay to a node, and the SNI host.
pub async fn read_client_hello(client: &mut (impl AsyncRead + Unpin)) -> Result<(Vec<u8>, Option<String>)> {
    let mut buffer = Vec::with_capacity(2048);
    let mut chunk = [0u8; 4096];
    loop {
        if let Hello::Complete { server_name } = parse_client_hello(&buffer)? { return Ok((buffer, server_name)); }
        let room = (MAXIMUM_HELLO_BYTES - buffer.len()).min(chunk.len());
        let read = client.read(&mut chunk[..room]).await.map_err(io)?;
        if read == 0 {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/ingress-io", "The client closed before its ClientHello"));
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
}

fn not_tls() -> Anomaly { Anomaly::incorrect("rtdb.multi/client-hello", "The client did not open with a TLS ClientHello") }
fn unknown(name: &str) -> Anomaly { Anomaly::new(AnomalyCategory::NotFound, UNKNOWN_DATABASE, format!("No database is named {name}")) }
fn hello_timeout() -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/hello-timeout", "The client did not send its ClientHello in time") }
fn io(error: std::io::Error) -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/ingress-io", error.to_string()) }

#[cfg(test)]
mod tests;
