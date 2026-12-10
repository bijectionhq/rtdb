use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::time::Duration;
use std::sync::{Arc, Mutex, Weak};
use rtdb_auth::{Authenticator, TrustRootLookup};
use rtdb_net::NetStream;
use rtdb_session::host::SessionHost;
use rtdb_value::error::{Anomaly, Result};
use tokio::io::AsyncWrite;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use crate::ServerConfig;

/// Sends an in-protocol PostgreSQL `ErrorResponse` (`53300` / `Busy::Overloaded`) when a listener
/// exhausts its connection permits (Pass N I09-63).
pub async fn refuse_over_capacity<W: AsyncWrite + Unpin>(
    stream: &mut W,
    memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<()> {
    let error = Anomaly::from_code(
        crate::errors::TOO_MANY_CONNECTIONS,
        "Too many client connections",
    );
    let mut writer = crate::wire::Writer::new(stream, Arc::clone(memory));
    writer.error(&error, rtdb_pg_codec::PgType::Json, true).await.map_err(crate::error::Failure::into_anomaly)
}

#[derive(Clone, Debug, Default)]
pub struct ServerStatus { pub active_connections: usize, pub pending_connections: usize, pub accepted_connections: u64, pub refused_connections: u64, pub stopped: bool }

#[derive(Clone)]
pub struct ServerHandle {
    address: SocketAddr,
    shutdown: CancellationToken,
    status: watch::Receiver<ServerStatus>,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
    registry: Weak<CancellationRegistry>,
    pooled: mpsc::Sender<NetStream>,
}
impl ServerHandle {
    pub fn address(&self) -> SocketAddr { self.address }
    pub fn shutdown(&self) { self.shutdown.cancel(); }
    pub fn status(&self) -> ServerStatus { self.status.borrow().clone() }
    pub fn watch_status(&self) -> watch::Receiver<ServerStatus> { self.status.clone() }
    pub fn serve_connection(&self, stream: NetStream) -> Result<()> {
        self.pooled.try_send(stream)
            .map_err(|_| Anomaly::from_code(crate::errors::POOL_CAPACITY, "The pool pgwire listener cannot accept this connection"))
    }
    /// The provider retains only published connection counts and their allocation ownership.
    pub fn metrics_provider(&self) -> Result<Arc<dyn rtdb_observe::CatalogMetrics>> {
        let reservation = self.memory.reserve(512)?;
        Ok(Arc::new(ConnectionMetrics { status: self.status.clone(), registry: self.registry.clone(), memory: Arc::clone(&self.memory), _reservation: reservation }))
    }
}
struct ConnectionMetrics { status: watch::Receiver<ServerStatus>, registry: Weak<CancellationRegistry>, memory: Arc<rtdb_budget::memory::MemoryBudget>, _reservation: Arc<rtdb_budget::memory::MemoryReservation> }
impl rtdb_observe::CatalogMetrics for ConnectionMetrics {
    fn metrics(&self) -> Result<rtdb_observe::CatalogRows<rtdb_observe::CatalogMetric>> {
        let reservation = self.memory.reserve(2048)?;
        let status = self.status.borrow();
        let active = self.registry.upgrade().map_or(0, |registry| registry.slots.lock().unwrap_or_else(|error| error.into_inner()).len());
        let rows = [("pgwire.active_connections", active), ("pgwire.pending_connections", status.pending_connections)].into_iter()
            .map(|(name, value)| rtdb_observe::CatalogMetric::Gauge { name: name.into(), tags: BTreeMap::new(), unit: None, value: value as f64 }).collect();
        Ok(rtdb_observe::CatalogRows::new(rows, reservation))
    }
}

pub struct ServerDriver { pooled: mpsc::Receiver<NetStream>, config: Arc<ServerConfig>, host: SessionHost, auth: Arc<Authenticator>, roots: Option<Arc<dyn TrustRootLookup>>, shutdown: CancellationToken, status: watch::Sender<ServerStatus>, registry: Arc<CancellationRegistry> }
impl ServerDriver {
    /// Serves handoff streams. A startup can use a capability chain when supplied with its cell's trust roots.
    pub fn without_listener(config: ServerConfig, host: SessionHost, auth: Arc<Authenticator>, roots: Option<Arc<dyn TrustRootLookup>>) -> Result<(ServerHandle, Self)> {
        if config.maximum_connections == 0 || config.maximum_message_bytes < 4 || config.maximum_message_bytes > 0x3fff_ffff || config.authentication_timeout.is_zero() {
            return Err(Anomaly::from_code(crate::errors::CONFIGURATION, "PostgreSQL capacities and authentication timeout must be positive"));
        }
        let address = config.address;
        let shutdown = host.node().cancellation().child_token();
        let (status, receiver) = watch::channel(ServerStatus::default());
        let (pooled_tx, pooled) = mpsc::channel(config.maximum_connections.saturating_add(config.pending_connections).max(16));
        let registry = Arc::new(CancellationRegistry { slots: Mutex::new(BTreeMap::new()), observer: host.execution_observer() });
        let handle = ServerHandle { address, shutdown: shutdown.clone(), status: receiver, memory: Arc::clone(host.memory()), registry: Arc::downgrade(&registry), pooled: pooled_tx };
        Ok((handle, Self { pooled, config: Arc::new(config), host, auth, roots, shutdown, status, registry }))
    }
    /// Request shutdown through the handle, then await this future through every connection join.
    pub async fn run(mut self) -> Result<()> {
        let cancellation = CancellationToken::new();
        let draining = CancellationToken::new();
        let mut tasks = JoinSet::new(); let mut pending: VecDeque<NetStream> = VecDeque::new(); let mut next_process = 0i32;
        let mut state = ServerStatus::default(); let mut failure = None;
        let mut pooled_open = true;
        'accept: loop {
            while tasks.len() < self.config.maximum_connections {
                let Some(stream) = pending.pop_front() else { break; };
                let Some(process) = next_process.checked_add(1) else { failure = Some(Anomaly::from_code(crate::errors::PROCESS_ID, "PostgreSQL connection identifier exhausted")); break 'accept; }; next_process = process;
                let connection = crate::connection::ConnectionDriver::new(next_process, stream, self.host.clone(), Arc::clone(&self.auth), self.roots.clone(), Arc::clone(&self.config), Arc::clone(&self.registry), cancellation.child_token(), draining.clone());
                tasks.spawn(connection.run());
            }
            state.active_connections = tasks.len(); state.pending_connections = pending.len(); self.status.send_replace(state.clone());
            let connection: Option<NetStream> = tokio::select! {
                biased;
                _ = self.shutdown.cancelled() => break,
                completion = tasks.join_next(), if !tasks.is_empty() => {
                    if let Some(Err(error)) = completion { failure = Some(Anomaly::from_code(crate::errors::CONNECTION_TASK, error.to_string())); break; }
                    None
                },
                pooled = self.pooled.recv(), if pooled_open => match pooled {
                    Some(stream) => {
                        state.accepted_connections = state.accepted_connections.saturating_add(1);
                        Some(stream)
                    }
                    None => {
                        pooled_open = false;
                        None
                    }
                },
            };
            if let Some(stream) = connection {
                if tasks.len() < self.config.maximum_connections || pending.len() < self.config.pending_connections {
                    pending.push_back(stream);
                } else {
                    state.refused_connections = state.refused_connections.saturating_add(1);
                    if let Some(observer) = self.host.execution_observer() { observer.connection_event(rtdb_observe::ConnectionEvent::Refused); }
                }
            }
        }
        pending.clear(); draining.cancel();
        let deadline = tokio::time::sleep(self.config.drain_timeout); tokio::pin!(deadline);
        while !tasks.is_empty() {
            tokio::select! { _ = &mut deadline => break, completion = tasks.join_next() => if let Some(Err(error)) = completion { if failure.is_none() { failure = Some(Anomaly::from_code(crate::errors::CONNECTION_TASK, error.to_string())); } } }
        }
        cancellation.cancel();
        while let Some(completion) = tasks.join_next().await { if let Err(error) = completion { if failure.is_none() { failure = Some(Anomaly::from_code(crate::errors::CONNECTION_TASK, error.to_string())); } } }
        state.active_connections = 0; state.pending_connections = 0; state.stopped = true; self.status.send_replace(state);
        failure.map_or(Ok(()), Err)
    }
}

#[derive(Default)]
pub(crate) struct CancellationRegistry { slots: Mutex<BTreeMap<i32, Weak<CancellationSlot>>>, observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>> }
impl CancellationRegistry {
    pub fn register(self: &Arc<Self>, process: i32) -> Registration { let slot = Arc::new(CancellationSlot::default()); self.slots.lock().unwrap_or_else(|error| error.into_inner()).insert(process, Arc::downgrade(&slot)); Registration { process, slot, registry: Arc::clone(self) } }
    pub fn cancel(&self, process: i32) { if let Some(slot) = self.slots.lock().unwrap_or_else(|error| error.into_inner()).get(&process).and_then(Weak::upgrade) { if let Some(observer) = &self.observer { observer.connection_event(rtdb_observe::ConnectionEvent::Cancelled); } slot.cancel(); } }
}
pub(crate) struct Registration { process: i32, pub slot: Arc<CancellationSlot>, registry: Arc<CancellationRegistry> }
impl Drop for Registration { fn drop(&mut self) { self.registry.slots.lock().unwrap_or_else(|error| error.into_inner()).remove(&self.process); } }
#[derive(Default)]
struct CancellationState { current: Option<CancellationToken>, peer_closed: bool }
#[derive(Default)]
pub(crate) struct CancellationSlot(Mutex<CancellationState>);
impl CancellationSlot {
    pub fn enter(self: &Arc<Self>, token: &CancellationToken) -> ActiveQuery { let mut state = self.0.lock().unwrap_or_else(|error| error.into_inner()); if state.peer_closed { token.cancel(); } state.current = Some(token.clone()); ActiveQuery(Arc::clone(self)) }
    fn cancel(&self) { if let Some(token) = self.0.lock().unwrap_or_else(|error| error.into_inner()).current.as_ref() { token.cancel(); } }
    pub fn peer_closed(&self) { let mut state = self.0.lock().unwrap_or_else(|error| error.into_inner()); state.peer_closed = true; if let Some(token) = &state.current { token.cancel(); } }
}
pub(crate) struct ActiveQuery(Arc<CancellationSlot>);
impl Drop for ActiveQuery { fn drop(&mut self) { self.0.0.lock().unwrap_or_else(|error| error.into_inner()).current = None; } }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_gauges_count_authenticated_registrations_and_retained_pending_status() {
        use rtdb_observe::CatalogMetrics;
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let registry = Arc::new(CancellationRegistry::default());
        let registration = registry.register(1);
        let (_, status) = watch::channel(ServerStatus { active_connections: 3, pending_connections: 4, ..Default::default() });
        let provider = ConnectionMetrics { status, registry: Arc::downgrade(&registry), _reservation: memory.reserve(512).unwrap(), memory };
        let rows = provider.metrics().unwrap();
        assert!(rows.rows().iter().any(|metric| matches!(metric, rtdb_observe::CatalogMetric::Gauge { name, value, .. } if name == "pgwire.active_connections" && *value == 1.0)));
        assert!(rows.rows().iter().any(|metric| matches!(metric, rtdb_observe::CatalogMetric::Gauge { name, value, .. } if name == "pgwire.pending_connections" && *value == 4.0)));
        drop(registration);
        assert!(provider.metrics().unwrap().rows().iter().any(|metric| matches!(metric, rtdb_observe::CatalogMetric::Gauge { name, value, .. } if name == "pgwire.active_connections" && *value == 0.0)));
    }

    #[test]
    fn cancel_targets_only_the_registered_active_query_and_does_not_latch() {
        let registry = Arc::new(CancellationRegistry::default());
        let registration = registry.register(7);
        let first = CancellationToken::new(); let active = registration.slot.enter(&first);
        registry.cancel(8); assert!(!first.is_cancelled());
        registry.cancel(7); assert!(first.is_cancelled()); drop(active);
        let second = CancellationToken::new(); let active = registration.slot.enter(&second);
        assert!(!second.is_cancelled()); drop(registration);
        registry.cancel(7); assert!(!second.is_cancelled()); drop(active);
    }

    #[test]
    fn peer_disconnect_cancels_current_and_later_queued_query_work() {
        let slot = Arc::new(CancellationSlot::default());
        let first = CancellationToken::new(); let active = slot.enter(&first);
        slot.peer_closed(); assert!(first.is_cancelled()); drop(active);
        let queued = CancellationToken::new(); let _active = slot.enter(&queued); assert!(queued.is_cancelled());
    }
}
