use std::{collections::BTreeMap, sync::{Arc, Mutex, Weak, atomic::Ordering}};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::error::Anomaly;
use uuid::Uuid;

use crate::node_runtime::registry::Leased;

pub enum ClientSessionError {
    Closed,
    WrongDeployment,
    PlacementChanged,
    WrongStoreDrainDeployment,
}

/// Attachments and native connections supplied by the session's serving host.
pub trait ClientSessionBackend {
    type Attachment: Send + Sync;
    type Principal: Send + Sync;
    type Connection: Leased;
    type Node;
    type Native;
    type Error;

    fn attachment(node: &Self::Node, database: &str) -> Option<Arc<Self::Attachment>>;
    fn open(node: &Self::Node, database: &str, principal: Arc<Self::Principal>) -> Result<Self::Native, Self::Error>;
    fn resource(native: Self::Native) -> Arc<Self::Connection>;
    fn status(error: ClientSessionError) -> Self::Error;
    fn memory_error(error: Anomaly) -> Self::Error;
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CallerOwner { Anonymous, Authenticated(Uuid) }
pub struct ResourceOwner<D> {
    principal: CallerOwner,
    placement: Option<Weak<D>>,
}
impl<D> ResourceOwner<D> {
    fn matches(&self, principal: CallerOwner, placement: Option<&Weak<D>>) -> bool {
        self.principal == principal && match (&self.placement, placement) {
            (Some(expected), Some(actual)) => expected.ptr_eq(actual),
            (None, None) => true,
            _ => false,
        }
    }
}
pub struct Caller<P> { pub owner: CallerOwner, pub principal: Arc<P>, pub mac: Option<[u8; 32]>, pub verified_credential: bool }
struct CatalogSelection { name: String, _reservation: Arc<MemoryReservation> }
enum ClientSessionState<C> {
    Open {
        connections: BTreeMap<String, (Arc<C>, Arc<MemoryReservation>)>,
        catalog: Option<CatalogSelection>,
    },
    Closed,
}
pub enum SessionPlacement<D> {
    Catalog { name: String, attachment: Weak<D>, exact_only: bool },
    ExactReplica { name: String, installation: Uuid, instance: Uuid },
}

impl<D> SessionPlacement<D> {
    pub fn catalog(name: String, database: &Arc<D>, exact_only: bool) -> Self {
        Self::Catalog { name, attachment: Arc::downgrade(database), exact_only }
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

#[derive(Default)]
struct StoreReadDrain {
    active: std::sync::atomic::AtomicUsize,
    finished: tokio::sync::Notify,
}

/// One admitted call, including all Flight-owned copies of its reply buffer.
pub struct StoreReadLease(Arc<StoreReadDrain>);

impl Drop for StoreReadLease {
    fn drop(&mut self) {
        if self.0.active.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.finished.notify_waiters();
        }
    }
}

pub struct ClientSession<B: ClientSessionBackend, R, T> {
    pub id: String,
    pub caller: Arc<Caller<B::Principal>>,
    pub fresh_replica: bool,
    pub store_release: Option<R>,
    pub timed_store: Option<T>,
    pub store_drain_enrolled: bool,
    pub exact_resume_principal: Option<String>,
    placement: Option<SessionPlacement<B::Attachment>>,
    state: Mutex<ClientSessionState<B::Connection>>,
    store_reads: Arc<StoreReadDrain>,
    _reservation: Arc<MemoryReservation>,
}

impl<B: ClientSessionBackend, R, T> ClientSession<B, R, T> {
    pub fn new(id: String, caller: Arc<Caller<B::Principal>>, placement: Option<SessionPlacement<B::Attachment>>, fresh_replica: bool,
        store_release: Option<R>, timed_store: Option<T>,
        store_drain_enrolled: bool, exact_resume_principal: Option<String>, reservation: Arc<MemoryReservation>) -> Self {
        Self {
            id, caller, placement, fresh_replica, store_release, timed_store, store_drain_enrolled,
            exact_resume_principal,
            state: Mutex::new(ClientSessionState::Open { connections: BTreeMap::new(), catalog: None }),
            store_reads: Arc::default(),
            _reservation: reservation,
        }
    }

    pub fn register_read(&self, register: impl FnOnce() -> Result<(), B::Error>) -> Result<(), B::Error> {
        let state = self.state.lock().expect("session lock");
        if matches!(*state, ClientSessionState::Closed) {
            return Err(B::status(ClientSessionError::Closed));
        }
        register()
    }

    pub fn enter_store_read(&self) -> Result<Arc<StoreReadLease>, B::Error> {
        let mut lease = None;
        self.register_read(|| {
            self.store_reads.active.fetch_add(1, Ordering::AcqRel);
            lease = Some(Arc::new(StoreReadLease(self.store_reads.clone())));
            Ok(())
        })?;
        Ok(lease.expect("Store reader registered under the session lock"))
    }

    pub async fn wait_store_reads(&self) {
        loop {
            let completion = self.store_reads.finished.notified();
            tokio::pin!(completion);
            completion.as_mut().enable();
            if self.store_reads.active.load(Ordering::Acquire) == 0 {
                return;
            }
            completion.await;
        }
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> { self._reservation.budget() }
    pub fn closed(&self) -> bool { matches!(*self.state.lock().expect("session lock"), ClientSessionState::Closed) }
    pub fn placed_database(&self) -> Option<&str> { self.placement.as_ref().map(SessionPlacement::name) }
    pub fn exact_read_only(&self) -> bool {
        matches!(self.placement, Some(SessionPlacement::Catalog { exact_only: true, .. } | SessionPlacement::ExactReplica { .. }))
    }
    pub fn exact_replica(&self) -> Option<(&str, Uuid, Uuid)> {
        match &self.placement {
            Some(SessionPlacement::ExactReplica { name, installation, instance }) => Some((name.as_str(), *installation, *instance)),
            _ => None,
        }
    }
    pub fn holds_attachment(&self, database: &B::Attachment) -> bool {
        self.placement.as_ref().and_then(SessionPlacement::attachment)
            .is_some_and(|attachment| std::ptr::eq(attachment.as_ptr(), database))
    }
    pub fn owner(&self) -> ResourceOwner<B::Attachment> {
        ResourceOwner { principal: self.caller.owner, placement: self.placement.as_ref().and_then(SessionPlacement::attachment).cloned() }
    }
    pub fn owns(&self, owner: &ResourceOwner<B::Attachment>) -> bool {
        owner.matches(self.caller.owner, self.placement.as_ref().and_then(SessionPlacement::attachment))
    }
    fn require_database(&self, database: &str, node: &B::Node) -> Result<Option<Arc<B::Attachment>>, B::Error> {
        match &self.placement {
            Some(SessionPlacement::Catalog { name, .. }) => {
                if database != name {
                    return Err(B::status(ClientSessionError::WrongDeployment));
                }
                let current = B::attachment(node, database).ok_or_else(|| B::status(ClientSessionError::PlacementChanged))?;
                if !self.holds_attachment(&current) { return Err(B::status(ClientSessionError::PlacementChanged)); }
                Ok(Some(current))
            }
            Some(SessionPlacement::ExactReplica { name, .. }) => {
                if database != name {
                    return Err(B::status(ClientSessionError::WrongDeployment));
                }
                Ok(None)
            }
            None => Ok(None),
        }
    }
    pub fn resolve_database(&self, header: Option<&str>, node: &B::Node) -> Result<(String, Option<Arc<B::Attachment>>), B::Error> {
        self.resolve_route(header, node, false)
    }

    pub fn resolve_close_route(&self, header: Option<&str>, node: &B::Node) -> Result<(String, Option<Arc<B::Attachment>>), B::Error> {
        self.resolve_route(header, node, true)
    }

    /// A Store close needs only the original session and the matching name.
    /// It does not open the live catalog or an attachment for that name.
    pub fn store_drain_database(&self, header: Option<&str>) -> Result<String, B::Error> {
        match self.placed_database() {
            Some(original) if header.is_some_and(|database| database != original) => {
                Err(B::status(ClientSessionError::WrongStoreDrainDeployment))
            },
            Some(original) => Ok(original.to_owned()),
            None => Ok(header.unwrap_or("xtdb").to_owned()),
        }
    }

    fn resolve_route(&self, header: Option<&str>, node: &B::Node, close: bool) -> Result<(String, Option<Arc<B::Attachment>>), B::Error> {
        let state = self.state.lock().expect("session lock");
        let catalog = match &*state {
            ClientSessionState::Open { catalog, .. } => catalog.as_ref().map(|selection| selection.name.as_str()),
            ClientSessionState::Closed if close => None,
            ClientSessionState::Closed => return Err(B::status(ClientSessionError::Closed)),
        };
        let database = header.or_else(|| self.placed_database()).or(catalog).unwrap_or("xtdb");
        let attachment = self.require_database(database, node)?;
        Ok((database.into(), attachment))
    }

    pub fn select_catalog(&self, name: Option<String>) -> Result<(), B::Error> {
        let selection = name.map(|name| Ok::<_, B::Error>(CatalogSelection { _reservation: self.memory().reserve(name.capacity() + 128).map_err(B::memory_error)?, name })).transpose()?;
        match &mut *self.state.lock().expect("session lock") { ClientSessionState::Open { catalog, .. } => { *catalog = selection; Ok(()) }, ClientSessionState::Closed => Err(B::status(ClientSessionError::Closed)) }
    }
    pub fn open_native(&self, database: &str, node: &B::Node) -> Result<B::Native, B::Error> {
        self.require_database(database, node)?;
        let identity = self.caller.principal.clone();
        let native = B::open(node, database, identity)?;
        self.require_database(database, node)?;
        Ok(native)
    }
    pub fn connection(&self, database: &str, node: &B::Node) -> Result<Arc<B::Connection>, B::Error> {
        self.require_database(database, node)?;
        let mut state = self.state.lock().expect("session lock");
        let ClientSessionState::Open { connections, .. } = &mut *state else { return Err(B::status(ClientSessionError::Closed)); };
        if let Some((connection, _)) = connections.get(database) { return Ok(Arc::clone(connection)); }
        let charge = self.memory().reserve(database.len() + 512).map_err(B::memory_error)?;
        let connection = B::resource(self.open_native(database, node)?);
        connections.insert(database.into(), (Arc::clone(&connection), charge)); Ok(connection)
    }
}

impl<B: ClientSessionBackend, R, T> ClientSession<B, R, T> {
    fn close_resources(&self) {
        let state = std::mem::replace(&mut *self.state.lock().expect("session lock"), ClientSessionState::Closed);
        if let ClientSessionState::Open { connections, .. } = state {
            for (connection, _) in connections.into_values() { connection.close(); }
        }
    }
}
impl<B: ClientSessionBackend, R: Send + Sync, T: Send + Sync> Leased for ClientSession<B, R, T> {
    fn close(&self) { self.close_resources(); }
    fn retain_close_on_expiry(&self) -> bool { self.store_release.is_some() }
    fn closed_reads_pending(&self) -> bool { self.store_reads.active.load(Ordering::Acquire) != 0 }
}
impl<B: ClientSessionBackend, R, T> Drop for ClientSession<B, R, T> { fn drop(&mut self) { self.close_resources(); } }
