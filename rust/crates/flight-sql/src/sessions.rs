//! Flight SQL client-session ownership, passive lease map (`FlightSessions`),
//! sweeper Active Object (`FlightSessionSweeper`), and pool-scoped `SessionStateKeyring`
//! (`FlightSessionKeyring`).
//!
//! Replaces `rtdb-session::connection::{ClientSession, ClientSessionBackend, ClientSessionKeys}`
//! (Pass N §3.1, §3.4, I09-21).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use hmac::{Hmac, Mac};
use rtdb_auth::Principal;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_effects::{Monotonic, Tick};
use rtdb_session::connection::{Caller, CallerOwner, NativeSession, NativeSessionService};
use rtdb_session::node_runtime::{Database, Node, registry::Leased};
use rtdb_session::portable::{SessionStateKey, SessionStateKeyring};
use sha2::Sha256;
use tokio_util::sync::CancellationToken;
use tonic::Status;
use uuid::Uuid;

use rtdb_native_api::flight::error::status;
use crate::state::{ConnectionResource, placement_changed};

/// Pool-scoped sealing keyring for Flight SQL tickets and session credential MACs,
/// replacing `ClientSessionKeys`'s per-listener random keys.
#[derive(Clone)]
pub struct FlightSessionKeyring {
    keyring: Arc<SessionStateKeyring>,
    mac_key: [u8; 32],
}

impl FlightSessionKeyring {
    pub fn from_pool_key(id: u32, key_bytes: [u8; 32]) -> Self {
        let keyring = Arc::new(SessionStateKeyring::new(SessionStateKey::new(id, key_bytes)));
        Self::new(keyring, key_bytes)
    }

    pub fn new(keyring: Arc<SessionStateKeyring>, mac_key: [u8; 32]) -> Self {
        Self { keyring, mac_key }
    }

    pub fn keyring(&self) -> &SessionStateKeyring {
        &self.keyring
    }

    pub fn credential_mac(&self, raw: &str) -> [u8; 32] {
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.mac_key).expect("HMAC key");
        mac.update(b"rtdb/flight-credential-mac/v1\0");
        mac.update(raw.as_bytes());
        mac.finalize().into_bytes().into()
    }
}

impl Default for FlightSessionKeyring {
    fn default() -> Self {
        let mut key = [0u8; 32];
        key[..16].copy_from_slice(Uuid::new_v4().as_bytes());
        key[16..].copy_from_slice(Uuid::new_v4().as_bytes());
        Self::from_pool_key(1, key)
    }
}

/// Passive map of Flight SQL leased entries owning values directly.
/// Closing a session is `take(&id)` — removing and consuming the entry with no closed state.
pub struct FlightSessions<K, V> {
    entries: Mutex<BTreeMap<K, LeaseEntry<V>>>,
    monotonic: Arc<dyn Monotonic>,
}

struct LeaseEntry<V> {
    value: V,
    expires_at: Tick,
}

impl<K: Ord + Clone, V> FlightSessions<K, V> {
    pub fn new(monotonic: Arc<dyn Monotonic>) -> Self {
        Self {
            entries: Mutex::new(BTreeMap::new()),
            monotonic,
        }
    }

    pub fn insert(&self, key: K, value: V, ttl: Duration) -> Option<V> {
        let expires_at = self.monotonic.now().checked_add(ttl).unwrap_or_else(|| self.monotonic.now());
        self.entries
            .lock()
            .expect("flight sessions lock")
            .insert(key, LeaseEntry { value, expires_at })
            .map(|old| old.value)
    }

    /// Consumes and returns the entry by value; closing is `take`.
    pub fn take(&self, key: &K) -> Option<V> {
        self.entries.lock().expect("flight sessions lock").remove(key).map(|entry| entry.value)
    }

    /// Extends the lease of `key` if present and not expired, returning true when found.
    pub fn touch(&self, key: &K, ttl: Duration) -> bool {
        let now = self.monotonic.now();
        let mut map = self.entries.lock().expect("flight sessions lock");
        let Some(entry) = map.get_mut(key) else { return false; };
        if entry.expires_at <= now {
            map.remove(key);
            return false;
        }
        entry.expires_at = now.checked_add(ttl).unwrap_or(now);
        true
    }

    pub fn len(&self) -> usize {
        self.entries.lock().expect("flight sessions lock").len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Removes and returns all entries whose lease expired at or before `now`.
    pub fn expire_idle(&self) -> Vec<(K, V)> {
        let now = self.monotonic.now();
        let mut map = self.entries.lock().expect("flight sessions lock");
        let expired_keys: Vec<K> = map
            .iter()
            .filter_map(|(k, entry)| (entry.expires_at <= now).then(|| k.clone()))
            .collect();
        let mut removed = Vec::with_capacity(expired_keys.len());
        for key in expired_keys {
            if let Some(entry) = map.remove(&key) {
                removed.push((key, entry.value));
            }
        }
        removed
    }

    /// Drains all entries on shutdown.
    pub fn drain_all(&self) -> Vec<(K, V)> {
        let mut map = self.entries.lock().expect("flight sessions lock");
        std::mem::take(&mut *map)
            .into_iter()
            .map(|(k, entry)| (k, entry.value))
            .collect()
    }
}

/// Active Object selecting over its sweep tick and shutdown to expire idle Flight SQL leases.
pub struct FlightSessionSweeper<K, V> {
    sessions: Arc<FlightSessions<K, V>>,
    interval: Duration,
    shutdown: CancellationToken,
}

impl<K: Ord + Clone + Send + 'static, V: Send + 'static> FlightSessionSweeper<K, V> {
    pub fn new(
        sessions: Arc<FlightSessions<K, V>>,
        interval: Duration,
        shutdown: CancellationToken,
    ) -> Self {
        Self {
            sessions,
            interval,
            shutdown,
        }
    }

    pub async fn run(self, mut on_expired: impl FnMut(K, V)) {
        let mut ticker = tokio::time::interval(self.interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                _ = self.shutdown.cancelled() => break,
                _ = ticker.tick() => {
                    for (key, value) in self.sessions.expire_idle() {
                        on_expired(key, value);
                    }
                }
            }
        }
        for (key, value) in self.sessions.drain_all() {
            on_expired(key, value);
        }
    }
}

pub(crate) struct ResourceOwner<D> {
    principal: CallerOwner,
    placement: Option<Weak<D>>,
}

impl<D> ResourceOwner<D> {
    fn matches(&self, principal: CallerOwner, placement: Option<&Weak<D>>) -> bool {
        self.principal == principal
            && match (&self.placement, placement) {
                (Some(expected), Some(actual)) => expected.ptr_eq(actual),
                (None, None) => true,
                _ => false,
            }
    }
}

pub(crate) enum SessionPlacement<D> {
    Catalog { name: String, attachment: Weak<D>, exact_only: bool },
    ExactReplica { name: String, installation: Uuid, instance: Uuid },
}

impl<D> SessionPlacement<D> {
    pub fn catalog(name: String, database: &Arc<D>, exact_only: bool) -> Self {
        Self::Catalog {
            name,
            attachment: Arc::downgrade(database),
            exact_only,
        }
    }

    pub fn name(&self) -> &str {
        match self {
            Self::Catalog { name, .. } | Self::ExactReplica { name, .. } => name.as_str(),
        }
    }

    fn attachment(&self) -> Option<&Weak<D>> {
        match self {
            Self::Catalog { attachment, .. } => Some(attachment),
            Self::ExactReplica { .. } => None,
        }
    }
}

struct CatalogSelection {
    name: String,
    _reservation: Arc<MemoryReservation>,
}

enum FlightSessionState {
    Open {
        connections: BTreeMap<String, (Arc<ConnectionResource>, Arc<MemoryReservation>)>,
        catalog: Option<CatalogSelection>,
    },
    Closed,
}

/// Concrete Flight SQL client session (no `ClientSessionBackend` trait indirection).
pub(crate) struct FlightClientSession {
    pub id: String,
    pub caller: Arc<Caller<Principal>>,
    pub fresh_replica: bool,
    placement: Option<SessionPlacement<Database>>,
    state: Mutex<FlightSessionState>,
    _reservation: Arc<MemoryReservation>,
}

impl FlightClientSession {
    pub fn new(
        id: String,
        caller: Arc<Caller<Principal>>,
        placement: Option<SessionPlacement<Database>>,
        fresh_replica: bool,
        reservation: Arc<MemoryReservation>,
    ) -> Self {
        Self {
            id,
            caller,
            placement,
            fresh_replica,
            state: Mutex::new(FlightSessionState::Open {
                connections: BTreeMap::new(),
                catalog: None,
            }),
            _reservation: reservation,
        }
    }

    pub fn register_read(&self, register: impl FnOnce() -> Result<(), Status>) -> Result<(), Status> {
        let state = self.state.lock().expect("session lock");
        if matches!(*state, FlightSessionState::Closed) {
            return Err(Status::not_found("session closed"));
        }
        register()
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> {
        self._reservation.budget()
    }

    pub fn closed(&self) -> bool {
        matches!(*self.state.lock().expect("session lock"), FlightSessionState::Closed)
    }

    pub fn placed_database(&self) -> Option<&str> {
        self.placement.as_ref().map(SessionPlacement::name)
    }

    pub fn exact_read_only(&self) -> bool {
        matches!(
            self.placement,
            Some(SessionPlacement::Catalog { exact_only: true, .. } | SessionPlacement::ExactReplica { .. })
        )
    }

    pub fn exact_replica(&self) -> Option<(&str, Uuid, Uuid)> {
        match &self.placement {
            Some(SessionPlacement::ExactReplica { name, installation, instance }) => {
                Some((name.as_str(), *installation, *instance))
            }
            _ => None,
        }
    }

    pub fn holds_attachment(&self, database: &Database) -> bool {
        self.placement
            .as_ref()
            .and_then(SessionPlacement::attachment)
            .is_some_and(|attachment| std::ptr::eq(attachment.as_ptr(), database))
    }

    pub fn owner(&self) -> ResourceOwner<Database> {
        ResourceOwner {
            principal: self.caller.owner,
            placement: self.placement.as_ref().and_then(SessionPlacement::attachment).cloned(),
        }
    }

    pub fn owns(&self, owner: &ResourceOwner<Database>) -> bool {
        owner.matches(
            self.caller.owner,
            self.placement.as_ref().and_then(SessionPlacement::attachment),
        )
    }

    fn require_database(&self, database: &str, node: &Node) -> Result<Option<Arc<Database>>, Status> {
        match &self.placement {
            Some(SessionPlacement::Catalog { name, .. }) => {
                if database != name {
                    return Err(Status::permission_denied(
                        "This Flight SQL session belongs to another deployment",
                    ));
                }
                let current = node.catalog().database(database).map_err(|_| placement_changed())?;
                if !self.holds_attachment(&current) {
                    return Err(placement_changed());
                }
                Ok(Some(current))
            }
            Some(SessionPlacement::ExactReplica { name, .. }) => {
                if database != name {
                    return Err(Status::permission_denied(
                        "This Flight SQL session belongs to another deployment",
                    ));
                }
                Ok(None)
            }
            None => Ok(None),
        }
    }

    pub fn resolve_database(
        &self,
        header: Option<&str>,
        node: &Node,
    ) -> Result<(String, Option<Arc<Database>>), Status> {
        self.resolve_route(header, node, false)
    }

    pub fn resolve_close_route(
        &self,
        header: Option<&str>,
        node: &Node,
    ) -> Result<(String, Option<Arc<Database>>), Status> {
        self.resolve_route(header, node, true)
    }

    fn resolve_route(
        &self,
        header: Option<&str>,
        node: &Node,
        close: bool,
    ) -> Result<(String, Option<Arc<Database>>), Status> {
        let state = self.state.lock().expect("session lock");
        let catalog = match &*state {
            FlightSessionState::Open { catalog, .. } => {
                catalog.as_ref().map(|selection| selection.name.as_str())
            }
            FlightSessionState::Closed if close => None,
            FlightSessionState::Closed => return Err(Status::not_found("session closed")),
        };
        let database = header.or_else(|| self.placed_database()).or(catalog).unwrap_or("xtdb");
        let attachment = self.require_database(database, node)?;
        Ok((database.into(), attachment))
    }

    pub fn select_catalog(&self, name: Option<String>) -> Result<(), Status> {
        let selection = name
            .map(|name| {
                Ok::<_, Status>(CatalogSelection {
                    _reservation: self.memory().reserve(name.capacity() + 128).map_err(status)?,
                    name,
                })
            })
            .transpose()?;
        match &mut *self.state.lock().expect("session lock") {
            FlightSessionState::Open { catalog, .. } => {
                *catalog = selection;
                Ok(())
            }
            FlightSessionState::Closed => Err(Status::not_found("session closed")),
        }
    }

    pub fn open_native(
        &self,
        database: &str,
        node: &Node,
    ) -> Result<NativeSession<NativeSessionService<Node>>, Status> {
        self.require_database(database, node)?;
        let identity = self.caller.principal.clone();
        let mut native = node.session(database, identity).map_err(status)?;
        native
            .state_mut()
            .set_application_name("XTDB Flight SQL")
            .map_err(status)?;
        self.require_database(database, node)?;
        Ok(native)
    }

    pub fn connection(&self, database: &str, node: &Node) -> Result<Arc<ConnectionResource>, Status> {
        self.require_database(database, node)?;
        let mut state = self.state.lock().expect("session lock");
        let FlightSessionState::Open { connections, .. } = &mut *state else {
            return Err(Status::not_found("session closed"));
        };
        if let Some((connection, _)) = connections.get(database) {
            return Ok(Arc::clone(connection));
        }
        let charge = self.memory().reserve(database.len() + 512).map_err(status)?;
        let connection = ConnectionResource::new(self.open_native(database, node)?);
        connections.insert(database.into(), (Arc::clone(&connection), charge));
        Ok(connection)
    }

    fn close_resources(&self) {
        let state = std::mem::replace(&mut *self.state.lock().expect("session lock"), FlightSessionState::Closed);
        if let FlightSessionState::Open { connections, .. } = state {
            for (connection, _) in connections.into_values() {
                connection.close();
            }
        }
    }
}

impl Leased for FlightClientSession {
    fn close(&self) {
        self.close_resources();
    }
}

impl Drop for FlightClientSession {
    fn drop(&mut self) {
        self.close_resources();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flight_sessions_take_closes_by_value_and_expires_idle_entries() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        )
        .unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let sessions = FlightSessions::new(Arc::clone(&monotonic));
            sessions.insert("s1".to_owned(), 10u32, Duration::from_secs(5));
            sessions.insert("s2".to_owned(), 20u32, Duration::from_secs(10));
            assert_eq!(sessions.len(), 2);

            // Close is take (by value, no closed state).
            assert_eq!(sessions.take(&"s1".to_owned()), Some(10));
            assert_eq!(sessions.take(&"s1".to_owned()), None);
            assert_eq!(sessions.len(), 1);

            // Touch keeps s2 alive; advancing past TTL expires it.
            monotonic.sleep(Duration::from_secs(4)).await;
            assert!(sessions.touch(&"s2".to_owned(), Duration::from_secs(10)));
            assert!(sessions.expire_idle().is_empty());

            monotonic.sleep(Duration::from_secs(11)).await;
            let expired = sessions.expire_idle();
            assert_eq!(expired, vec![("s2".to_owned(), 20)]);
            assert!(sessions.is_empty());
        });
    }

    #[test]
    fn flight_session_sweeper_drains_on_shutdown() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        )
        .unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let sessions = Arc::new(FlightSessions::new(monotonic));
            sessions.insert("s1".to_owned(), 42u32, Duration::from_secs(60));
            let shutdown = CancellationToken::new();
            let sweeper = FlightSessionSweeper::new(
                Arc::clone(&sessions),
                Duration::from_secs(10),
                shutdown.clone(),
            );
            let collected = Arc::new(Mutex::new(Vec::new()));
            let collected_clone = Arc::clone(&collected);
            let task = tokio::spawn(async move {
                sweeper
                    .run(move |k, v| {
                        collected_clone.lock().unwrap().push((k, v));
                    })
                    .await;
            });
            shutdown.cancel();
            task.await.unwrap();
            assert_eq!(*collected.lock().unwrap(), vec![("s1".to_owned(), 42)]);
        });
    }
}
