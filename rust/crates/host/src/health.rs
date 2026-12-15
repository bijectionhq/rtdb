use std::{convert::Infallible, sync::Arc, time::Duration};

use bytes::Bytes;
use http::{Method, Request, Response, StatusCode};
use http_body_util::Full;
use hyper::{body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use rtdb_auth::Authenticator;
use rtdb_budget::memory::MemoryBudget;
use rtdb_session::node_runtime::Node;
use rtdb_value::error::{Anomaly, Result};
use rtdb_net::{NetAddress, Network};
use rtdb_net::listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening};
use tokio_util::sync::CancellationToken;

const CONNECTION_BYTES: usize = 64 * 1024;

mod admin;
mod checks;
use admin::AdminRoutes;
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
        MemoryBudget::new(self.maximum_connections.saturating_mul(CONNECTION_BYTES))
    }
}
impl Default for HealthConfig {
    fn default() -> Self { Self { address: NetAddress::Tcp(([127, 0, 0, 1], 0).into()), maximum_connections: 64, header_timeout: Duration::from_secs(30), drain_timeout: Duration::from_secs(5) } }
}

#[derive(Clone)]
pub struct HealthHandle { address: NetAddress, cancellation: CancellationToken }
impl HealthHandle {
    pub fn address(&self) -> &NetAddress { &self.address }
    pub fn shutdown(&self) { self.cancellation.cancel(); }
}

pub struct HealthDriver {
    listener: Listening,
    accept: Arc<AcceptMetrics>,
    health: Arc<HealthApplication>,
    operator: Option<Arc<OperatorApplication>>,
    memory: Arc<MemoryBudget>,
    config: HealthConfig,
    cancellation: CancellationToken,
}
impl HealthDriver {
    /// Binds without spawning; the caller runs and joins the returned driver before releasing the node.
    pub async fn bind(
        config: HealthConfig, network: &dyn Network, memory: Arc<MemoryBudget>,
        parent: &CancellationToken,
    ) -> Result<(HealthHandle, Self)> {
        if config.maximum_connections == 0 || config.header_timeout.is_zero() { return Err(Anomaly::from_code(crate::errors::HEALTH_INVALID_CONFIG, "Health connection capacity and header timeout must be positive")); }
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
        Ok((handle, Self { listener, accept, health, operator: None, memory, config, cancellation }))
    }

    /// Stage 5 owns the sole temporary exception, authenticated loopback finish-block.
    pub fn attach_finish_block(&mut self, node: Node, auth: Arc<Authenticator>) {
        if self.config.address.as_tcp().is_some_and(|bound| bound.ip().to_canonical().is_loopback()) {
            self.operator = Some(Arc::new(OperatorApplication {
                admin: AdminRoutes::new(node, auth), health: Arc::clone(&self.health),
            }));
        }
    }

    /// The accept loop's totals, for the owner to publish.
    pub(crate) fn accept_metrics(&self) -> &Arc<AcceptMetrics> { &self.accept }

    pub async fn run(self) -> Result<()> {
        self.listener.run(move |stream| {
            let health = Arc::clone(&self.health);
            let operator = self.operator.clone();
            let memory = Arc::clone(&self.memory);
            let cancellation = self.cancellation.clone();
            let header_timeout = self.config.header_timeout;
            async move {
                let Ok(_reservation) = memory.reserve(CONNECTION_BYTES) else { return };
                let peer = stream.peer_addr().as_tcp().map(|address| address.ip().to_canonical());
                // A loopback peer of a loopback-bound listener reaches the operator application; any other peer reaches
                // only the public health checks, which cannot route to operator work.
                let operator = operator.zip(peer.filter(|peer| peer.is_loopback()));
                let mut http = http1::Builder::new();
                http.timer(TokioTimer::new()).header_read_timeout(header_timeout).max_buf_size(16 * 1024).max_headers(64);
                let request_cancellation = cancellation.clone();
                let connection = http.serve_connection(TokioIo::new(stream), service_fn(move |request| {
                    let health = Arc::clone(&health);
                    let operator = operator.clone();
                    let cancellation = request_cancellation.clone();
                    async move {
                        match operator {
                            Some((operator, peer)) => operator.respond(request, peer, cancellation).await,
                            None => health.respond(request).await,
                        }
                    }
                }));
                tokio::pin!(connection);
                tokio::select! {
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

enum Probe {
    Started,
    Alive,
    Ready,
}

/// The public health checks, served to every peer.
struct HealthApplication {
    checks: HealthChecks,
}

impl HealthApplication {
    async fn respond(&self, request: Request<Incoming>) -> std::result::Result<Response<Full<Bytes>>, Infallible> {
        let probe = match request.uri().path() {
            "/healthz/started" => Probe::Started,
            "/healthz/alive" => Probe::Alive,
            "/healthz/ready" => Probe::Ready,
            _ => return Ok(text(404, "Not found")),
        };
        if request.method() != Method::GET {
            return Ok(text(405, "Method not allowed"));
        }
        let check = match probe {
            Probe::Started => self.checks.started(),
            Probe::Alive => self.checks.alive(),
            Probe::Ready => self.checks.ready(),
        };
        Ok(text(check.status, check.body))
    }
}

/// The authenticated operator routes and the health checks, served only to a loopback peer of a loopback-bound listener.
struct OperatorApplication {
    admin: AdminRoutes,
    health: Arc<HealthApplication>,
}

impl OperatorApplication {
    async fn respond(
        &self, request: Request<Incoming>, peer: std::net::IpAddr, cancellation: CancellationToken,
    ) -> std::result::Result<Response<Full<Bytes>>, Infallible> {
        if request.uri().path() == "/system/finish-block" {
            return Ok(self.admin.respond(request, peer, &cancellation).await);
        }
        self.health.respond(request).await
    }
}

fn text(status: u16, body: &'static str) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::from_static(body.as_bytes())));
    *response.status_mut() = StatusCode::from_u16(status).expect("static HTTP status");
    response.headers_mut().insert(http::header::CONTENT_TYPE, http::HeaderValue::from_static("text/plain; charset=utf-8"));
    response.headers_mut().insert(http::header::CACHE_CONTROL, http::HeaderValue::from_static("no-store"));
    response
}
