//! A `Deployment::Local` node's developer listener: plaintext pgwire and gRPC on loopback, beside its client front.
//! It hands each accepted connection to the same pgwire and gRPC services the front, the peer relay and the cell ingress
//! reach; no other deployment binds one.

use std::sync::Arc;

use futures::future::BoxFuture;
use logkeeper_contract::effects::Monotonic;
use rtdb_net::{BoundListener, NetAddress, Network, listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening}};
use rtdb_value::error::{Anomaly, Result};
use tokio_util::sync::CancellationToken;

use crate::config::NodeConfiguration;
use crate::metrics::MetricRegistration;
use crate::runtime::ServerHandle;
use crate::spec::LocalListener;

/// The bound sockets of a [`LocalListener`], before the node's supervision runs their accept loops.
pub(crate) struct BoundLocal {
    pgwire: Option<Bound<rtdb_pgwire::ServerHandle>>,
    grpc: Option<Bound<rtdb_grpc::server::ServerHandle>>,
    monotonic: Arc<dyn Monotonic>,
}

struct Bound<S> {
    listener: Box<dyn BoundListener>,
    address: NetAddress,
    service: S,
    connections: usize,
    metrics: Arc<AcceptMetrics>,
    _registration: MetricRegistration,
}

/// Binds each address `local` names to the service the node serves on it.
/// - Errors: a named protocol the node does not serve, a failed bind, or a passwordless root over a bound address that
///   is not loopback.
pub(crate) async fn bind(
    local: &LocalListener, server: &ServerHandle, network: &Arc<dyn Network>, config: &NodeConfiguration,
    monotonic: &Arc<dyn Monotonic>,
) -> Result<BoundLocal> {
    let pgwire = match local.pgwire() {
        Some(address) => {
            let service = server.pgwire().cloned().ok_or_else(|| unserved("pgwire"))?;
            let listener = network.bind(address.into()).await?;
            let bound = listener.local_addr();
            config.require_bound_local_root_loopback(bound.as_tcp())?;
            let connections = config.pgwire.as_ref().map_or(1, |settings| settings.connections);
            let metrics = Arc::new(AcceptMetrics::default());
            let _registration = server.metric_registry().register_accept("local_pgwire", Arc::clone(&metrics))?;
            Some(Bound { listener, address: bound, service, connections, metrics, _registration })
        }
        None => None,
    };
    let grpc = match local.grpc() {
        Some(address) => {
            let service = server.grpc().cloned().ok_or_else(|| unserved("gRPC"))?;
            let listener = network.bind(address.into()).await?;
            let bound = listener.local_addr();
            config.require_bound_local_root_loopback(bound.as_tcp())?;
            let metrics = Arc::new(AcceptMetrics::default());
            let _registration = server.metric_registry().register_accept("local_grpc", Arc::clone(&metrics))?;
            Some(Bound { listener, address: bound, service, connections: AcceptConfig::default().max_connections, metrics, _registration })
        }
        None => None,
    };
    Ok(BoundLocal { pgwire, grpc, monotonic: Arc::clone(monotonic) })
}

impl BoundLocal {
    pub(crate) fn pgwire_address(&self) -> Option<NetAddress> { self.pgwire.as_ref().map(|bound| bound.address.clone()) }

    pub(crate) fn grpc_address(&self) -> Option<NetAddress> { self.grpc.as_ref().map(|bound| bound.address.clone()) }

    /// The accept loops, each running until `cancellation` fires.
    pub(crate) fn serve(self, memory: Arc<rtdb_budget::memory::MemoryBudget>, cancellation: CancellationToken) -> Vec<BoxFuture<'static, Result<()>>> {
        let mut loops: Vec<BoxFuture<'static, Result<()>>> = Vec::new();
        if let Some(bound) = self.pgwire {
            let Bound { listener, service, connections, metrics, _registration, .. } = bound;
            let accept = Listening::new(listener, ListenerMode::Plain, AcceptConfig { max_connections: connections, ..AcceptConfig::default() },
                metrics, Arc::clone(&self.monotonic), cancellation.child_token());
            loops.push(Box::pin(async move {
                let _registration = _registration;
                accept.run(
                    move |stream| {
                        let _ = service.serve_connection(stream);
                        async {}
                    },
                    move |mut stream| {
                        let memory = Arc::clone(&memory);
                        async move { let _ = rtdb_pgwire::refuse_over_capacity(&mut stream, &memory).await; }
                    },
                ).await
            }));
        }
        if let Some(bound) = self.grpc {
            let Bound { listener, service, connections, metrics, _registration, .. } = bound;
            let accept = Listening::new(listener, ListenerMode::Plain, AcceptConfig { max_connections: connections, ..AcceptConfig::default() },
                metrics, Arc::clone(&self.monotonic), cancellation.child_token());
            loops.push(Box::pin(async move {
                let _registration = _registration;
                service.listen(accept).await
            }));
        }
        loops
    }
}

fn unserved(protocol: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_NODE_CONFIG, format!("The local listener names {protocol}, which this node does not serve"))
}
