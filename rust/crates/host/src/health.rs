use std::{collections::BTreeMap, convert::Infallible, sync::Arc, time::Duration};

use bytes::Bytes;
use http::{Method, Request, Response, StatusCode};
use http_body_util::Full;
use hyper::{body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_session::node_runtime::Node;
use rtdb_observe::CatalogMetrics;
use rtdb_value::error::{Anomaly, Result};
use rtdb_net::{NetAddress, Network};
use rtdb_net::listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening};
use tokio_util::sync::CancellationToken;

mod checks;
pub use checks::{HealthChecks, HealthResponse};

#[derive(Clone, Debug)]
pub struct HealthConfig {
    pub address: NetAddress,
    pub maximum_connections: usize,
    pub header_timeout: Duration,
    pub drain_timeout: Duration,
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

pub struct HealthDriver { listener: Listening, application: Arc<HealthApplication>, config: HealthConfig, cancellation: CancellationToken }
impl HealthDriver {
    /// Binds without spawning; the caller runs and joins the returned driver before releasing the node.
    pub async fn bind(config: HealthConfig, network: &dyn Network, node: Node, metrics: Arc<dyn CatalogMetrics>, parent: &CancellationToken) -> Result<(HealthHandle, Self)> {
        if config.maximum_connections == 0 || config.header_timeout.is_zero() { return Err(Anomaly::from_code(crate::errors::HEALTH_INVALID_CONFIG, "Health connection capacity and header timeout must be positive")); }
        let memory = Arc::clone(node.memory());
        let checks = HealthChecks::new(node);
        let listener = network.bind(config.address.clone()).await?;
        let address = listener.local_addr();
        let cancellation = parent.child_token();
        let handle = HealthHandle { address, cancellation: cancellation.clone() };
        let listener = Listening::new(
            listener,
            ListenerMode::Plain,
            AcceptConfig { max_connections: config.maximum_connections, ..Default::default() },
            Arc::new(AcceptMetrics::default()),
            network.monotonic().clone(),
            cancellation.clone(),
        ).with_shutdown_grace(config.drain_timeout);
        Ok((handle, Self { listener, application: Arc::new(HealthApplication { checks, metrics, memory }), config, cancellation }))
    }

    pub async fn run(self) -> Result<()> {
        self.listener.run(move |stream| {
            let application = self.application.clone();
            let cancellation = self.cancellation.clone();
            let header_timeout = self.config.header_timeout;
            async move {
                let Ok(_reservation) = application.memory.reserve(64 * 1024) else { return };
                let mut http = http1::Builder::new();
                http.timer(TokioTimer::new()).header_read_timeout(header_timeout).max_buf_size(16 * 1024).max_headers(64);
                let connection = http.serve_connection(TokioIo::new(stream), service_fn(move |request| Arc::clone(&application).respond(request)));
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

struct HealthApplication { checks: HealthChecks, metrics: Arc<dyn CatalogMetrics>, memory: Arc<MemoryBudget> }
impl HealthApplication {
    async fn respond(self: Arc<Self>, request: Request<Incoming>) -> std::result::Result<Response<Full<Bytes>>, Infallible> {
        let response = match self.route(request.method(), request.uri().path(), request.uri().query()).await {
            Ok(response) => response,
            Err(error) => Response::builder().status(StatusCode::INTERNAL_SERVER_ERROR).body(Full::new(Bytes::from(format!("Exception when calling endpoint - {error}")))).unwrap_or_else(|_| Response::new(Full::new(Bytes::new()))),
        };
        Ok(response)
    }
    async fn route(&self, method: &Method, path: &str, query: Option<&str>) -> Result<Response<Full<Bytes>>> {
        let known = matches!(path, "/" | "/metrics" | "/healthz/started" | "/healthz/alive" | "/healthz/ready" | "/system/finish-block");
        if known && ((path == "/system/finish-block" && method != Method::POST) || (path != "/system/finish-block" && method != Method::GET)) {
            return response(HealthResponse { status: 405, headers: BTreeMap::new(), body: "Method not allowed".into() }, &self.memory);
        }
        let check = match path {
            "/" => HealthResponse { status: 200, headers: BTreeMap::from([("Content-Type".into(), "text/html; charset=utf-8".into())]), body: INDEX.into() },
            "/metrics" => {
                let rows = self.metrics.sample().await?;
                let bytes = crate::prometheus::render(rows.rows(), &self.memory)?;
                return Response::builder().status(200).header("Content-Type", "text/plain; version=0.0.4").body(Full::new(bytes)).map_err(io_error);
            }
            "/healthz/started" => self.checks.started(),
            "/healthz/alive" => self.checks.alive().await?,
            "/healthz/ready" => self.checks.ready(),
            "/system/finish-block" => self.checks.finish_block(query.and_then(raw_database)).await,
            _ => HealthResponse { status: 404, headers: BTreeMap::new(), body: "Not found".into() },
        };
        response(check, &self.memory)
    }
}

fn raw_database(query: &str) -> Option<&str> { query.split('&').filter_map(|entry| entry.strip_prefix("db=")).find(|value| !value.is_empty()) }
struct ResponseText { text: String, _reservation: Arc<MemoryReservation> }
impl AsRef<[u8]> for ResponseText { fn as_ref(&self) -> &[u8] { self.text.as_bytes() } }
fn response(response: HealthResponse, memory: &Arc<MemoryBudget>) -> Result<Response<Full<Bytes>>> {
    let reservation = memory.reserve(response.body.capacity().checked_add(1024).ok_or_else(|| io_error("Health response size overflow"))?)?;
    let mut builder = Response::builder().status(response.status);
    for (key, value) in response.headers { builder = builder.header(key, value); }
    builder.body(Full::new(Bytes::from_owner(ResponseText { text: response.body, _reservation: reservation }))).map_err(io_error)
}
fn io_error(error: impl std::fmt::Display) -> Anomaly { Anomaly::from_code(crate::errors::HTTP, error.to_string()) }

const INDEX: &str = "<!DOCTYPE html>\n<html>\n<head><title>XTDB Healthz API</title></head>\n<body>\n  <h1>XTDB Healthz API</h1>\n  <p>See <a href=\"https://docs.xtdb.com/ops/config/monitoring.html\">Monitoring</a> and <a href=\"https://docs.xtdb.com/ops/maintenance.html\">Maintenance</a> documentation for details on using this API endpoint.</p>\n</body>\n</html>\n";
