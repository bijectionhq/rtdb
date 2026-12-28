use std::collections::BTreeMap;
use std::time::Duration;
use std::sync::{Arc, Mutex, Weak};
use rtdb_auth::{Authenticator, admission::{LoginPlaces, actor_shares}};
use rtdb_net::NetStream;
use rtdb_session::host::SessionHost;
use rtdb_value::error::{Anomaly, Result};
use tokio::io::AsyncWrite;
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use crate::ServerConfig;

/// Sends an in-protocol PostgreSQL `ErrorResponse` (`53300` / `Busy::Overloaded`) when a listener
/// exhausts its connection permits (Pass N I09-63).
pub async fn refuse_over_capacity<W: AsyncWrite + Unpin>(
    stream: &mut W,
    memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<()> {
    let error = over_capacity();
    let mut writer = crate::wire::Writer::new(stream, Arc::clone(memory));
    writer.error(&error, rtdb_storage_encoding::pg_type::PgType::Json, true).await.map_err(crate::error::Failure::into_anomaly)
}

pub(crate) fn over_capacity() -> Anomaly {
    Anomaly::from_code(crate::errors::TOO_MANY_CONNECTIONS, "Too many client connections")
}

/// How long the refusal of a connection past capacity may take to write.
const REFUSAL_WRITE: Duration = Duration::from_secs(1);

/// `active_connections` counts every connection served, one that has not authenticated included.
#[derive(Clone, Debug, Default)]
pub struct ServerStatus { pub active_connections: usize, pub accepted_connections: u64, pub refused_connections: u64, pub stopped: bool }

#[derive(Clone)]
pub struct ServerHandle {
    shutdown: CancellationToken,
    status: watch::Receiver<ServerStatus>,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
    registry: Weak<CancellationRegistry>,
    pooled: mpsc::Sender<NetStream>,
}
impl ServerHandle {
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
        let rows = [("pgwire.active_connections", active), ("pgwire.pending_connections", status.active_connections.saturating_sub(active))].into_iter()
            .map(|(name, value)| rtdb_observe::CatalogMetric::Gauge { name: name.into(), tags: BTreeMap::new(), unit: None, value: value as f64 }).collect();
        Ok(rtdb_observe::CatalogRows::new(rows, reservation))
    }
}

pub struct ServerDriver { pooled: mpsc::Receiver<NetStream>, config: Arc<ServerConfig>, host: SessionHost, auth: Arc<Authenticator>, shutdown: CancellationToken, status: watch::Sender<ServerStatus>, registry: Arc<CancellationRegistry> }
impl ServerDriver {
    /// Serves handoff streams.
    pub fn without_listener(config: ServerConfig, host: SessionHost, auth: Arc<Authenticator>) -> Result<(ServerHandle, Self)> {
        if config.maximum_connections == 0 || config.maximum_connections > Semaphore::MAX_PERMITS || config.pending_connections == 0 || config.maximum_message_bytes < 4 || config.maximum_message_bytes > 0x3fff_ffff || config.authentication_timeout.is_zero() || config.startup_message_timeout.is_zero() {
            return Err(Anomaly::from_code(crate::errors::CONFIGURATION, "PostgreSQL capacities and startup timeouts must be positive"));
        }
        let shutdown = host.node().cancellation().child_token();
        let (status, receiver) = watch::channel(ServerStatus::default());
        let (pooled_tx, pooled) = mpsc::channel(config.maximum_connections.saturating_add(config.pending_connections).max(16));
        let registry = Arc::new(CancellationRegistry { slots: Mutex::new(BTreeMap::new()), observer: host.execution_observer() });
        let handle = ServerHandle { shutdown: shutdown.clone(), status: receiver, memory: Arc::clone(host.memory()), registry: Arc::downgrade(&registry), pooled: pooled_tx };
        Ok((handle, Self { pooled, config: Arc::new(config), host, auth, shutdown, status, registry }))
    }
    /// Request shutdown through the handle, then await this future through every connection join.
    pub async fn run(mut self) -> Result<()> {
        let cancellation = CancellationToken::new();
        let draining = CancellationToken::new();
        let mut tasks = JoinSet::new(); let mut refusals = JoinSet::new(); let mut process = 0i32;
        // A connection takes a session only once it has authenticated, so peers that never do take none.
        // Pre-auth connections are capped per source (IPv4 / IPv6-/64) via LoginPlaces, and active sessions
        // are capped per principal via actor_shares so no single tenant can starve others.
        let sessions = Arc::new(Semaphore::new(self.config.maximum_connections));
        let logins = Arc::new(LoginPlaces::new(self.config.pending_connections));
        let shares = actor_shares(self.config.maximum_connections, &self.auth, false);
        let connections = self.config.maximum_connections.saturating_add(self.config.pending_connections);
        let mut state = ServerStatus::default();
        let mut pooled_open = true;
        loop {
            while refusals.try_join_next().is_some() {}
            state.active_connections = tasks.len(); self.status.send_replace(state.clone());
            let connection: Option<NetStream> = tokio::select! {
                biased;
                _ = self.shutdown.cancelled() => break,
                completion = tasks.join_next(), if !tasks.is_empty() => {
                    ended(completion);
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
                let login_place = if tasks.len() < connections {
                    logins.try_acquire(stream.peer_addr().as_tcp())
                } else {
                    None
                };
                if let Some(login_place) = login_place {
                    process = self.registry.unused_after(process);
                    let connection = crate::connection::ConnectionDriver::new(
                        process, stream, self.host.clone(), Arc::clone(&self.auth), Arc::clone(&self.config),
                        Arc::clone(&sessions), Arc::clone(&shares), login_place, Arc::clone(&self.registry),
                        cancellation.child_token(), draining.clone(),
                    );
                    tasks.spawn(connection.run());
                } else {
                    state.refused_connections = state.refused_connections.saturating_add(1);
                    if let Some(observer) = self.host.execution_observer() { observer.connection_event(rtdb_observe::ConnectionEvent::Refused); }
                    if refusals.len() < self.config.pending_connections {
                        let (mut stream, memory) = (stream, Arc::clone(self.host.memory()));
                        let clock = self.host.monotonic();
                        refusals.spawn(async move { let _ = rtdb_net::timeout(clock.as_ref(), REFUSAL_WRITE, refuse_over_capacity(&mut stream, &memory)).await; });
                    }
                }
            }
        }
        drop(refusals); draining.cancel();
        let clock = self.host.monotonic();
        let mut deadline = clock.sleep(self.config.drain_timeout);
        while !tasks.is_empty() {
            tokio::select! { biased; _ = &mut deadline => break, completion = tasks.join_next() => ended(completion) }
        }
        cancellation.cancel();
        while let Some(completion) = tasks.join_next().await { ended(Some(completion)); }
        state.active_connections = 0; state.stopped = true; self.status.send_replace(state);
        Ok(())
    }
}

/// A connection's own failure was answered to its client. A panic ends that connection alone: what one client can
/// send must never end the sessions of the others.
fn ended(completion: Option<std::result::Result<Result<()>, tokio::task::JoinError>>) {
    if let Some(Err(error)) = completion {
        tracing::error!(panicked = error.is_panic(), "A PostgreSQL connection task failed; its connection is closed and the listener goes on");
    }
}

#[derive(Default)]
pub(crate) struct CancellationRegistry { slots: Mutex<BTreeMap<i32, (i32, Weak<CancellationSlot>)>>, observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>> }
impl CancellationRegistry {
    /// The next connection identifier: positive, and past `process` until the identifiers wrap. One still registered is
    /// skipped, so a long-lived listener never runs out and never gives two sessions the same one.
    fn unused_after(&self, process: i32) -> i32 {
        let slots = self.slots.lock().unwrap_or_else(|error| error.into_inner());
        let mut next = process;
        loop {
            next = next.checked_add(1).unwrap_or(1);
            if !slots.contains_key(&next) { return next; }
        }
    }
    /// `secret` is what BackendKeyData gave this session's client, and only a CancelRequest that states it cancels.
    pub fn register(self: &Arc<Self>, process: i32, secret: i32) -> Registration { let slot = Arc::new(CancellationSlot::default()); self.slots.lock().unwrap_or_else(|error| error.into_inner()).insert(process, (secret, Arc::downgrade(&slot))); Registration { process, slot, registry: Arc::clone(self) } }
    /// Cancels what `process` runs, if `secret` is that session's. A CancelRequest arrives on a connection of its own that
    /// never authenticates, and identifiers are consecutive, so the secret is all that tells the session's client from
    /// anyone else who can connect. A wrong one is not answered.
    pub fn cancel(&self, process: i32, secret: i32) { if let Some(slot) = self.slots.lock().unwrap_or_else(|error| error.into_inner()).get(&process).filter(|(expected, _)| *expected == secret).and_then(|(_, slot)| slot.upgrade()) { if let Some(observer) = &self.observer { observer.connection_event(rtdb_observe::ConnectionEvent::Cancelled); } slot.cancel(); } }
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
        let registration = registry.register(1, 0);
        let (_, status) = watch::channel(ServerStatus { active_connections: 5, ..Default::default() });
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
        let registration = registry.register(7, 99);
        let first = CancellationToken::new(); let active = registration.slot.enter(&first);
        registry.cancel(8, 99); assert!(!first.is_cancelled());
        registry.cancel(7, 0); registry.cancel(7, 98); assert!(!first.is_cancelled(), "only the session's secret cancels");
        registry.cancel(7, 99); assert!(first.is_cancelled()); drop(active);
        let second = CancellationToken::new(); let active = registration.slot.enter(&second);
        assert!(!second.is_cancelled()); drop(registration);
        registry.cancel(7, 99); assert!(!second.is_cancelled()); drop(active);
    }

    #[test]
    fn connection_identifiers_wrap_and_skip_the_registered() {
        let registry = Arc::new(CancellationRegistry::default());
        let _long_lived = registry.register(1, 5);
        assert_eq!(registry.unused_after(0), 2);
        assert_eq!(registry.unused_after(i32::MAX), 2);
        assert_eq!(registry.unused_after(i32::MAX - 1), i32::MAX);
    }

    #[test]
    fn peer_disconnect_cancels_current_and_later_queued_query_work() {
        let slot = Arc::new(CancellationSlot::default());
        let first = CancellationToken::new(); let active = slot.enter(&first);
        slot.peer_closed(); assert!(first.is_cancelled()); drop(active);
        let queued = CancellationToken::new(); let _active = slot.enter(&queued); assert!(queued.is_cancelled());
    }

    #[test]
    fn preauth_login_places_and_principal_shares_leave_headroom_for_other_sources_and_tenants() {
        use std::net::SocketAddr;
        use rtdb_auth::admission::ActorShares;

        let logins = LoginPlaces::new(4);
        let from = |ip: &str| Some(SocketAddr::new(ip.parse().unwrap(), 5432));
        let mut flood: Vec<_> = (0..3)
            .map(|host| logins.try_acquire(from(&format!("2001:db8::{host}"))).unwrap())
            .collect();
        assert!(logins.try_acquire(from("2001:db8::99")).is_none(), "one /64 source cannot exhaust pending logins");
        let legitimate = logins.try_acquire(from("192.0.2.10")).unwrap();
        assert!(logins.try_acquire(from("192.0.2.11")).is_none(), "global pending login cap reached");
        drop(legitimate);
        flood.pop();
        assert!(logins.try_acquire(from("2001:db8::99")).is_some());

        let shares = ActorShares::of(4);
        let tenant_a: Vec<_> = std::iter::from_fn(|| shares.take([0xaa; 32])).collect();
        assert_eq!(tenant_a.len(), 3, "one principal cannot hold all active pgwire sessions");
        let tenant_b = shares.take([0xbb; 32]).unwrap();
        drop((tenant_a, tenant_b));
        assert_eq!(shares.holders(), 0);
    }
}
