//! One edge TLS listener splices pgwire by SNI or terminates a cell-wide HTTP/2 session.

use std::{collections::BTreeMap, future::Future};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use rtdb_net::{tls::PendingTls, BoundListener, NetStream, Network, dial_name, timeout};
use rtdb_net::listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening};
use rtdb_value::error::{Anomaly, Result};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use rtdb_cell_membership::routing::{Candidate, CellRouter};

use super::front::{GRPC_ALPN, PGWIRE_ALPN};
use super::opening_step::{admissible_limits, reserve_connection};

#[allow(clippy::indexing_slicing, reason = "The label scan proves its index is in bounds.")]
#[path = "ingress_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ingress_step;
use ingress_step as step;

/// Bound the first flight even when the handshake spans multiple TLS records.
const MAXIMUM_HELLO_BYTES: u64 = 4 * (5 + (1 << 14));

enum Connection {
    Pgwire { client: NetStream, pool: String, first: Vec<u8> },
    Http2(NetStream),
}

async fn handshake(client: NetStream, tls: Arc<rustls::ServerConfig>) -> Result<Connection> {
    let pending = PendingTls::read(client, MAXIMUM_HELLO_BYTES).await?;
    let hello = pending.hello();
    let protocol = hello.alpn().and_then(|mut offers| {
        let first = offers.next()?;
        offers.next().is_none().then_some(first)
    });
    match protocol {
        Some(PGWIRE_ALPN) => {
            let pool = hello.server_name().and_then(sni_pool)
                .ok_or_else(|| Anomaly::from_code(crate::edge::errors::SNI, "The client must name the pool by SNI"))?;
            let (client, first) = pending.into_splice();
            Ok(Connection::Pgwire { client, pool, first })
        }
        Some(GRPC_ALPN) => Ok(Connection::Http2(pending.terminate(tls).await?)),
        _ => Err(Anomaly::from_code(crate::edge::errors::CLIENT_HELLO, "Offer exactly one ALPN: postgresql or h2")),
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum IngressTopology {
    #[default]
    Shared,
    ThreadPerCore(std::num::NonZeroUsize),
}


impl IngressTopology {
    /// Stable worker index for an already numbered logical shard.
    /// TCP flow selection itself belongs to the kernel.
    #[cfg(any(test, feature = "test-support"))]
    pub fn worker_for_shard(self, shard: u64) -> usize {
        match self {
            Self::Shared => 0,
            Self::ThreadPerCore(count) => (shard % count.get() as u64) as usize,
        }
    }
}

#[derive(Clone)]
pub struct IngressOptions {
    pub topology: IngressTopology,
    /// Candidates offered the connection before the client is closed (O5: `k = 3`).
    pub k: usize,
    /// Deadline for the ClientHello and, for HTTP/2, the rest of the handshake.
    pub hello_within: Duration,
    /// How long a node may take to answer the ClientHello.
    pub node_within: Duration,
    /// How long established connections may finish after the listener stops.
    pub shutdown_grace: Duration,
    pub maximum_connections: usize,
    /// Bounds spliced pgwire connections that name the same pool.
    pub maximum_connections_per_pool: usize,
    /// How long the edge reuses a pool’s ranked candidates.
    pub route_ttl: Duration,
}

impl Default for IngressOptions {
    fn default() -> Self {
        Self {
            topology: IngressTopology::Shared,
            k: 3,
            hello_within: Duration::from_secs(10),
            node_within: Duration::from_secs(10),
            shutdown_grace: Duration::ZERO,
            maximum_connections: 4096,
            maximum_connections_per_pool: 4096,
            route_ttl: Duration::from_secs(2),
        }
    }
}

pub struct Splice {
    network: Arc<dyn Network>,
    router: Arc<CellRouter>,
    options: IngressOptions,
    per_pool: Mutex<BTreeMap<String, usize>>,
}

impl Splice {
    pub fn new(network: Arc<dyn Network>, router: Arc<CellRouter>, options: IngressOptions) -> Result<Arc<Self>> {
        if !admissible_limits(options.maximum_connections, options.maximum_connections_per_pool, options.k, Semaphore::MAX_PERMITS) {
            return Err(Anomaly::from_code(crate::edge::errors::INGRESS_LIMITS, "Ingress connection limits and k must be positive"));
        }
        Ok(Arc::new(Self {
            network, router,
            per_pool: Mutex::default(),
            options,
        }))
    }

    async fn splice(self: &Arc<Self>, mut client: NetStream, pool: String, hello: Vec<u8>) -> Result<()> {
        let _connection = self.admit_pool(&pool)
            .ok_or_else(|| Anomaly::overloaded(rtdb_value::error::Overload::Connections, "This pool has reached its connection limit"))?;
        let key = client.peer_addr().to_string();
        let candidates = self.router.ranked_members(&pool, &key);
        let Some((mut node, first)) = self.offer(candidates, &hello).await? else {
            return Err(Anomaly::from_code(crate::edge::errors::NO_NODE, format!("No node serves pool {pool} now")));
        };
        client.write_all(&first).await.map_err(io)?;
        tokio::io::copy_bidirectional(&mut client, &mut node).await.map_err(io)?;
        Ok(())
    }

    async fn offer(&self, candidates: impl Iterator<Item = Candidate>, hello: &[u8]) -> Result<Option<(NetStream, Vec<u8>)>> {
        for candidate in candidates.take(self.options.k) {
            // A node advertises where its client front bound; one that serves no client protocol is never offered.
            let Some(addr) = candidate.record.client() else { continue };
            let reply = self.offer_to(addr, hello).await.map_err(|error| {
                step::offer_failure(error.is(&rtdb_domain::errors::MEMBER_IPV4.kind), error)
            });
            if let Some(answered) = step::offer_result(reply)? {
                return Ok(Some(answered));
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
            Ok(step::answered(read).then(|| {
                first.truncate(read);
                (node, first)
            }))
        };
        step::node_deadline(timeout(self.network.monotonic().as_ref(), self.options.node_within, attempt).await)
    }

    fn admit_pool(self: &Arc<Self>, name: &str) -> Option<PoolConnection> {
        let mut counts = self.per_pool.lock();
        let count = counts.entry(name.to_owned()).or_default();
        *count = reserve_connection(*count, self.options.maximum_connections_per_pool)?;
        Some(PoolConnection { splice: Arc::clone(self), name: name.to_owned() })
    }
}

struct PoolConnection { splice: Arc<Splice>, name: String }

impl Drop for PoolConnection {
    fn drop(&mut self) {
        let mut counts = self.splice.per_pool.lock();
        if let Some(count) = counts.get_mut(&self.name) {
            *count = step::released(*count);
            if step::vacant(*count) { counts.remove(&self.name); }
        }
    }
}

/// One permit covers the entire connection, including protocol selection and any TLS handshake.
pub async fn serve<F>(
    listener: Box<dyn BoundListener>, splice: Arc<Splice>, mut tls: rustls::ServerConfig,
    http2: impl Fn(NetStream) -> F + Send + Sync + 'static, cancellation: CancellationToken,
) -> Result<()>
where
    F: Future<Output = Result<()>> + Send + 'static,
{
    tls.alpn_protocols = vec![GRPC_ALPN.to_vec()];
    let tls = Arc::new(tls);
    let http2 = Arc::new(http2);
    let listening = Listening::new(
        listener,
        ListenerMode::Plain,
        AcceptConfig { max_connections: splice.options.maximum_connections, ..Default::default() },
        Arc::new(AcceptMetrics::default()),
        splice.network.monotonic().clone(),
        cancellation,
    ).with_shutdown_grace(splice.options.shutdown_grace);
    listening.run(move |client| {
        let (splice, tls, http2) = (splice.clone(), tls.clone(), http2.clone());
        async move {
            let opening = timeout(splice.network.monotonic().as_ref(), splice.options.hello_within, handshake(client, tls)).await;
            let result = match opening.unwrap_or_else(|| Err(hello_timeout())) {
                Ok(Connection::Pgwire { client, pool, first }) => splice.splice(client, pool, first).await,
                Ok(Connection::Http2(stream)) => http2(stream).await,
                Err(error) => Err(error),
            };
            if let Err(error) = result {
                tracing::debug!(target: "rtdb_cell::edge::ingress", code = %error.code.name, "Edge connection ended");
            }
        }
    }, |_| async {}).await
}

/// The first DNS label of the pool hostname.
pub fn sni_pool(host: &str) -> Option<String> {
    let label = host.get(..step::label_end(host.as_bytes()))?.to_ascii_lowercase();
    rtdb_domain::names::PoolName::try_from(label).ok().map(String::from)
}

fn hello_timeout() -> Anomaly { Anomaly::from_code(crate::edge::errors::HELLO_TIMEOUT, "The client did not finish opening in time") }
fn io(error: std::io::Error) -> Anomaly { Anomaly::from_code(crate::edge::errors::INGRESS_IO, error.to_string()) }

#[cfg(test)]
mod tests;
