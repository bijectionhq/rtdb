//! A `Deployment::Local` node's developer listener: plaintext pgwire and gRPC on loopback, beside its client front.
//! It hands each accepted connection to the same pgwire and gRPC services the front, the peer relay and the cell ingress
//! reach; no other deployment binds one.

use std::{net::SocketAddr, num::NonZeroUsize, sync::Arc};

use futures::future::BoxFuture;
use bijection_effects::Monotonic;
use rtdb_net::{BoundListener, NetAddress, Network, listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening}};
use rtdb_value::error::{Anomaly, Result};
use tokio_util::sync::CancellationToken;

use crate::config::NodeConfiguration;
use rtdb_observe::registry::MetricRegistration;
use crate::runtime::ServerHandle;
use crate::spec::{IngressTopology, LocalListener};

/// The bound sockets of a [`LocalListener`], before the node's supervision runs their accept loops.
pub(crate) struct BoundLocal {
    #[cfg(feature = "pgwire")]
    pgwire: Option<Bound<rtdb_pgwire::ServerHandle>>,
    grpc: Option<Grpc>,
    monotonic: Arc<dyn Monotonic>,
}

#[path = "local_listener_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod local_listener_step;

type Grpc = local_listener_step::Grpc<
    Bound<rtdb_grpc::server::ServerHandle>, crate::reactors::Reactors, MetricRegistration,
>;
type Bound<S> = local_listener_step::Bound<
    Box<dyn BoundListener>, NetAddress, S, Arc<AcceptMetrics>, MetricRegistration,
>;
type AcceptLoop = BoxFuture<'static, Result<()>>;

/// Binds each address `local` names to the service the node serves on it.
/// - Errors: a named protocol the node does not serve, a failed bind, or a passwordless root over a bound address that
///   is not loopback.
pub(crate) async fn bind(
    local: &LocalListener, server: &ServerHandle, network: &Arc<dyn Network>, config: &NodeConfiguration,
    monotonic: &Arc<dyn Monotonic>,
) -> Result<BoundLocal> {
    #[cfg(feature = "pgwire")]
    let pgwire = match local.pgwire() {
        Some(address) => Some(bind_pgwire(address, server, network, config).await?),
        None => None,
    };
    #[cfg(not(feature = "pgwire"))]
    if local.pgwire().is_some() {
        return Err(unserved("pgwire"));
    }
    let grpc = match (local.grpc(), local.grpc_topology()) {
        (Some(address), IngressTopology::ThreadPerCore(count)) => Some(bind_dedicated(address, count, server, network, config).await?),
        (Some(address), IngressTopology::Shared) => Some(bind_shared(address, server, network, config).await?),
        (None, _) => None,
    };
    Ok(BoundLocal {
        #[cfg(feature = "pgwire")]
        pgwire,
        grpc,
        monotonic: Arc::clone(monotonic),
    })
}

#[cfg(feature = "pgwire")]
async fn bind_pgwire(
    address: SocketAddr, server: &ServerHandle, network: &Arc<dyn Network>, config: &NodeConfiguration,
) -> Result<Bound<rtdb_pgwire::ServerHandle>> {
    let service = server.pgwire().cloned().ok_or_else(|| unserved("pgwire"))?;
    let listener = network.bind(address.into()).await?;
    let bound = listener.local_addr();
    config.require_bound_local_root_loopback(bound.as_tcp())?;
    // The service serves as many again that are starting up or bring a CancelRequest.
    let connections = config.pgwire.as_ref().map_or(1, |settings| settings.connections.saturating_mul(2));
    let metrics = Arc::new(AcceptMetrics::default());
    let _registration = server.metric_registry().register_accept("local_pgwire", Arc::clone(&metrics))?;
    Ok(Bound { listener, address: bound, service, connections, metrics, _registration })
}

/// Binds one reactor for each of `count` threads, all on the same address.
async fn bind_dedicated(
    address: SocketAddr, count: NonZeroUsize, server: &ServerHandle, network: &Arc<dyn Network>, config: &NodeConfiguration,
) -> Result<Grpc> {
    let router = server.grpc_router.clone().ok_or_else(|| unserved("gRPC"))?;
    let metrics = Arc::new(AcceptMetrics::default());
    let registration = server.metric_registry().register_accept("local_grpc", metrics.clone())?;
    let network = network.clone();
    let workers = crate::reactors::Reactors::bind(address, count, move |index, address, stop| {
        let max_connections = crate::reactors::quota(AcceptConfig::default().max_connections, count, index)?;
        let listener = network.bind_reuse_port(address)?;
        let bound = listener.local_addr().as_tcp().ok_or_else(|| unserved("TCP"))?;
        let accept = Listening::new(listener, ListenerMode::Plain, AcceptConfig { max_connections, ..Default::default() },
            metrics.clone(), network.monotonic().clone(), stop.clone());
        let (handle, driver) = rtdb_grpc::server::ServerDriver::new(stop);
        let router = router.as_ref().clone();
        Ok((bound, async move {
            tokio::try_join!(handle.listen(accept), driver.run(router))?;
            Ok(())
        }))
    }).await?;
    config.require_bound_local_root_loopback(Some(workers.address))?;
    Ok(Grpc::Dedicated(workers, registration))
}

async fn bind_shared(
    address: SocketAddr, server: &ServerHandle, network: &Arc<dyn Network>, config: &NodeConfiguration,
) -> Result<Grpc> {
    let service = server.grpc().cloned().ok_or_else(|| unserved("gRPC"))?;
    let listener = network.bind(address.into()).await?;
    let bound = listener.local_addr();
    config.require_bound_local_root_loopback(bound.as_tcp())?;
    let metrics = Arc::new(AcceptMetrics::default());
    let _registration = server.metric_registry().register_accept("local_grpc", Arc::clone(&metrics))?;
    Ok(Grpc::Shared(Bound {
        listener, address: bound, service, connections: AcceptConfig::default().max_connections, metrics, _registration,
    }))
}

impl BoundLocal {
    pub(crate) fn pgwire_address(&self) -> Option<NetAddress> {
        #[cfg(feature = "pgwire")]
        {
            local_listener_step::bound_address(self.pgwire.as_ref()).cloned()
        }
        #[cfg(not(feature = "pgwire"))]
        {
            None
        }
    }

    pub(crate) fn grpc_address(&self) -> Option<NetAddress> {
        let shared = local_listener_step::shared(self.grpc.as_ref());
        let dedicated = local_listener_step::dedicated(self.grpc.as_ref());
        local_listener_step::grpc_address(
            local_listener_step::bound_address(shared).cloned(),
            dedicated.map(|workers| workers.address.into()),
        )
    }

    /// The accept loops, each running until `cancellation` fires.
    pub(crate) fn serve(
        self, memory: Arc<rtdb_budget::memory::MemoryBudget>, cancellation: CancellationToken,
    ) -> Vec<AcceptLoop> {
        #[cfg(feature = "pgwire")]
        let has_pgwire = self.pgwire.is_some();
        #[cfg(not(feature = "pgwire"))]
        let has_pgwire = {
            let _ = memory;
            false
        };
        let count = local_listener_step::loop_count(has_pgwire, self.grpc.is_some());
        let (shared, dedicated) = local_listener_step::services(self.grpc);
        #[cfg(feature = "pgwire")]
        let pgwire = self.pgwire.map(|bound| pgwire_loop(bound, memory, &self.monotonic, &cancellation));
        #[cfg(not(feature = "pgwire"))]
        let pgwire: Option<AcceptLoop> = None;
        let shared = shared.map(|bound| shared_loop(bound, &self.monotonic, &cancellation));
        let dedicated = dedicated.map(|(workers, registration)| -> AcceptLoop {
            Box::pin(async move {
                let _registration = registration;
                workers.run(cancellation.cancelled_owned()).await
            })
        });
        let mut loops = Vec::with_capacity(count);
        loops.extend(local_listener_step::ordered(pgwire, shared, dedicated).into_iter().flatten());
        loops
    }
}

#[cfg(feature = "pgwire")]
fn pgwire_loop(
    bound: Bound<rtdb_pgwire::ServerHandle>, memory: Arc<rtdb_budget::memory::MemoryBudget>,
    monotonic: &Arc<dyn Monotonic>, cancellation: &CancellationToken,
) -> AcceptLoop {
    let Bound { listener, service, connections, metrics, _registration, .. } = bound;
    let accept = Listening::new(listener, ListenerMode::Plain, AcceptConfig { max_connections: connections, ..AcceptConfig::default() },
        metrics, Arc::clone(monotonic), cancellation.child_token());
    Box::pin(async move {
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
    })
}

fn shared_loop(
    bound: Bound<rtdb_grpc::server::ServerHandle>,
    monotonic: &Arc<dyn Monotonic>, cancellation: &CancellationToken,
) -> AcceptLoop {
    let Bound { listener, service, connections, metrics, _registration, .. } = bound;
    let accept = Listening::new(listener, ListenerMode::Plain, AcceptConfig { max_connections: connections, ..AcceptConfig::default() },
        metrics, Arc::clone(monotonic), cancellation.child_token());
    Box::pin(async move {
        let _registration = _registration;
        service.listen(accept).await
    })
}

fn unserved(protocol: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_NODE_CONFIG, format!("The local listener names {protocol}, which this node does not serve"))
}
