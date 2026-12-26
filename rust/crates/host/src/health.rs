#[cfg(feature = "servers")]
use std::convert::Infallible;
use std::{sync::Arc, time::Duration};

#[cfg(feature = "servers")]
use bytes::Bytes;
#[cfg(feature = "servers")]
use http::{Method, Request, Response, StatusCode};
#[cfg(feature = "servers")]
use http_body_util::Full;
#[cfg(feature = "servers")]
use hyper::{body::Incoming, server::conn::http1, service::service_fn};
#[cfg(feature = "servers")]
use hyper_util::rt::{TokioIo, TokioTimer};
use rtdb_budget::memory::MemoryBudget;
#[cfg(feature = "servers")]
use rtdb_value::error::{Anomaly, Result};
use rtdb_net::NetAddress;
#[cfg(feature = "servers")]
use rtdb_net::Network;
#[cfg(feature = "servers")]
use rtdb_net::listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening};
use tokio_util::sync::CancellationToken;

const CONNECTION_BYTES: usize = 64 * 1024;

#[path = "health_step.rs"]
#[cfg_attr(not(feature = "servers"), allow(dead_code, reason = "Only a node with client servers listens for probes."))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod health_step;

mod checks;
pub use checks::{HealthChecks, HealthResponse};

#[derive(Clone, Debug)]
pub struct HealthConfig {
    pub address: NetAddress,
    pub maximum_connections: usize,
    pub header_timeout: Duration,
    pub drain_timeout: Duration,
}
impl HealthConfig {
    /// Control and ingress have no engine budget. Bound their probes by the connection capacity.
    pub(crate) fn connection_budget(&self) -> Arc<MemoryBudget> {
        MemoryBudget::new(health_step::budget_bytes(self.maximum_connections, CONNECTION_BYTES))
    }
}
impl Default for HealthConfig {
    fn default() -> Self {
        let (maximum_connections, header, drain) = health_step::default_limits();
        Self {
            address: NetAddress::Tcp(health_step::default_address().into()), maximum_connections,
            header_timeout: Duration::from_secs(header), drain_timeout: Duration::from_secs(drain),
        }
    }
}

#[derive(Clone)]
pub struct HealthHandle { address: NetAddress, cancellation: CancellationToken }
impl HealthHandle {
    pub fn address(&self) -> &NetAddress { &self.address }
    pub fn shutdown(&self) { self.cancellation.cancel(); }
}

#[cfg(feature = "servers")]
pub struct HealthDriver {
    listener: Listening,
    accept: Arc<AcceptMetrics>,
    health: Arc<HealthApplication>,
    memory: Arc<MemoryBudget>,
    config: HealthConfig,
    cancellation: CancellationToken,
}
#[cfg(feature = "servers")]
impl HealthDriver {
    /// Binds without spawning; the caller runs and joins the returned driver before releasing the node.
    pub async fn bind(
        config: HealthConfig, network: &dyn Network, memory: Arc<MemoryBudget>,
        parent: &CancellationToken,
    ) -> Result<(HealthHandle, Self)> {
        if !health_step::admits_config(config.maximum_connections, config.header_timeout.is_zero()) { return Err(Anomaly::from_code(crate::errors::HEALTH_INVALID_CONFIG, "Health connection capacity and header timeout must be positive")); }
        let listener = network.bind(config.address.clone()).await?;
        let address = listener.local_addr();
        let cancellation = parent.child_token();
        let health = Arc::new(HealthApplication { checks: HealthChecks::new(cancellation.clone()) });
        let config = HealthConfig { address: address.clone(), ..config };
        let handle = HealthHandle { address, cancellation: cancellation.clone() };
        let accept = Arc::new(AcceptMetrics::default());
        let listener = Listening::new(
            listener,
            ListenerMode::Plain,
            AcceptConfig { max_connections: config.maximum_connections, ..Default::default() },
            Arc::clone(&accept),
            network.monotonic().clone(),
            cancellation.clone(),
        ).with_shutdown_grace(config.drain_timeout);
        Ok((handle, Self { listener, accept, health, memory, config, cancellation }))
    }

    /// The accept loop's totals, for the owner to publish.
    pub(crate) fn accept_metrics(&self) -> &Arc<AcceptMetrics> { &self.accept }

    pub async fn run(self) -> Result<()> {
        self.listener.run(move |stream| {
            let health = Arc::clone(&self.health);
            let memory = Arc::clone(&self.memory);
            let cancellation = self.cancellation.clone();
            let header_timeout = self.config.header_timeout;
            async move {
                let Ok(_reservation) = memory.reserve(CONNECTION_BYTES) else { return };
                let buffer = health_step::read_buffer_bytes(CONNECTION_BYTES);
                let mut http = http1::Builder::new();
                http.timer(TokioTimer::new()).header_read_timeout(header_timeout).max_buf_size(buffer).max_headers(health_step::header_count(buffer));
                let connection = http.serve_connection(TokioIo::new(stream), service_fn(move |request| {
                    let health = Arc::clone(&health);
                    async move { health.respond(request).await }
                }));
                tokio::pin!(connection);
                tokio::select! {
                    biased;
                    _ = &mut connection => (),
                    _ = cancellation.cancelled() => {
                        connection.as_mut().graceful_shutdown();
                        let _ = connection.await;
                    }
                }
            }
        }, |_| async {}).await
    }
}

#[cfg(feature = "servers")]
enum Probe {
    Started,
    Alive,
    Ready,
}

/// The public health checks, served to every peer.
#[cfg(feature = "servers")]
struct HealthApplication {
    checks: HealthChecks,
}

#[cfg(feature = "servers")]
impl HealthApplication {
    async fn respond(&self, request: Request<Incoming>) -> std::result::Result<Response<Full<Bytes>>, Infallible> {
        let probe = match request.uri().path() {
            "/healthz/started" => Probe::Started,
            "/healthz/alive" => Probe::Alive,
            "/healthz/ready" => Probe::Ready,
            _ => return Ok(text(404, "Not found")),
        };
        if let Some(status) = health_step::method_refusal(request.method() == Method::GET) {
            return Ok(text(status, "Method not allowed"));
        }
        let check = match probe {
            Probe::Started => self.checks.started(),
            Probe::Alive => self.checks.alive(),
            Probe::Ready => self.checks.ready(),
        };
        Ok(text(check.status, check.body))
    }
}

#[cfg(feature = "servers")]
fn text(status: u16, body: &'static str) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::from_static(body.as_bytes())));
    *response.status_mut() = StatusCode::from_u16(health_step::sent_status(status)).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    response.headers_mut().insert(http::header::CONTENT_TYPE, http::HeaderValue::from_static("text/plain; charset=utf-8"));
    response.headers_mut().insert(http::header::CACHE_CONTROL, http::HeaderValue::from_static("no-store"));
    response
}
