//! Flight SQL client sessions and the pool-scoped `SessionStateKeyring` that seals their tickets
//! (`FlightSessionKeyring`).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use hmac::{Hmac, Mac};
use rtdb_auth::Principal;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_session::{connection::Caller, session::Session};
use rtdb_session::node_runtime::{Database, Node, registry::Leased};
use rtdb_session::portable::SessionStateKeyring;
use sha2::Sha256;
use tonic::Status;
use uuid::Uuid;
use zeroize::Zeroizing;

use rtdb_wire::grpc::anomaly as status;
use crate::service::LeasePlace;
use crate::state::{ConnectionResource, PlacementOwner, ResourceOwner, placement_changed};

/// The node's pool-scoped session-state keyring (its `SessionHost`'s), which seals Flight SQL tickets, and the key
/// that fingerprints the credentials a session was authenticated with. Sessions are leased on one server and never
/// hand off, so the credential key is the server's own, drawn when it is built.
#[derive(Clone)]
pub struct FlightSessionKeyring {
    keyring: Arc<SessionStateKeyring>,
    mac_key: Zeroizing<[u8; 32]>,
}

impl FlightSessionKeyring {
    pub fn new(keyring: Arc<SessionStateKeyring>) -> Self {
        let mut mac_key = Zeroizing::new([0u8; 32]);
        rtdb_effects::entropy::fill_random_bytes(&mut *mac_key);
        Self { keyring, mac_key }
    }

    pub fn keyring(&self) -> &SessionStateKeyring {
        &self.keyring
    }

    #[allow(clippy::expect_used, reason = "HMAC takes a key of any length.")]
    pub fn credential_mac(&self, raw: &str) -> [u8; 32] {
        let mut mac = Hmac::<Sha256>::new_from_slice(self.mac_key.as_slice()).expect("HMAC key");
        mac.update(b"rtdb/flight-credential-mac/v1\0");
        mac.update(raw.as_bytes());
        mac.finalize().into_bytes().into()
    }
}

/// The database a placed session is bound to: either an attached local catalog entry or an
/// on-demand pool database opened on a disaggregated stateless analytical reader node.
pub(crate) enum SessionPlacement<D> {
    Catalog {
        name: String,
        attachment: Weak<D>,
    },
    Stateless {
        name: String,
        database_id: rtdb_value::coord::DatabaseId,
    },
}

impl<D> SessionPlacement<D> {
    pub fn catalog(name: String, database: &Arc<D>) -> Self {
        Self::Catalog { name, attachment: Arc::downgrade(database) }
    }

    pub fn stateless(name: String, database_id: rtdb_value::coord::DatabaseId) -> Self {
        Self::Stateless { name, database_id }
    }

    pub fn name(&self) -> &str {
        match self {
            Self::Catalog { name, .. } | Self::Stateless { name, .. } => name.as_str(),
        }
    }

    fn attachment(&self) -> Option<&Weak<D>> {
        match self {
            Self::Catalog { attachment, .. } => Some(attachment),
            Self::Stateless { .. } => None,
        }
    }

    pub fn stateless_database_id(&self) -> Option<rtdb_value::coord::DatabaseId> {
        match self {
            Self::Stateless { database_id, .. } => Some(*database_id),
            Self::Catalog { .. } => None,
        }
    }

    fn owner_placement(&self) -> PlacementOwner<D> {
        match self {
            Self::Catalog { attachment, .. } => PlacementOwner::Catalog(attachment.clone()),
            Self::Stateless { database_id, .. } => PlacementOwner::Stateless(*database_id),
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
    placement: Option<SessionPlacement<Database>>,
    state: Mutex<FlightSessionState>,
    _place: LeasePlace,
    _reservation: Arc<MemoryReservation>,
}

impl FlightClientSession {
    pub fn new(
        id: String,
        caller: Arc<Caller<Principal>>,
        placement: Option<SessionPlacement<Database>>,
        place: LeasePlace,
        reservation: Arc<MemoryReservation>,
    ) -> Self {
        Self {
            id,
            caller,
            placement,
            state: Mutex::new(FlightSessionState::Open {
                connections: BTreeMap::new(),
                catalog: None,
            }),
            _place: place,
            _reservation: reservation,
        }
    }

    /// Each change of the state is one step, so the lock goes on after a panic under it, and the session still closes.
    fn state(&self) -> MutexGuard<'_, FlightSessionState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn register_read(&self, register: impl FnOnce() -> Result<(), Status>) -> Result<(), Status> {
        let state = self.state();
        if matches!(*state, FlightSessionState::Closed) {
            return Err(Status::not_found("session closed"));
        }
        register()
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> {
        self._reservation.budget()
    }

    pub fn closed(&self) -> bool {
        matches!(*self.state(), FlightSessionState::Closed)
    }

    pub fn placed_database(&self) -> Option<&str> {
        self.placement.as_ref().map(SessionPlacement::name)
    }

    pub fn is_stateless_placement(&self) -> bool {
        self.stateless_database_id().is_some()
    }

    pub fn stateless_database_id(&self) -> Option<rtdb_value::coord::DatabaseId> {
        self.placement.as_ref().and_then(SessionPlacement::stateless_database_id)
    }

    pub fn holds_attachment(&self, database: &Database) -> bool {
        self.placement
            .as_ref()
            .and_then(SessionPlacement::attachment)
            .is_some_and(|attachment| std::ptr::eq(attachment.as_ptr(), database))
    }

    pub fn owner(&self) -> ResourceOwner<Database> {
        ResourceOwner::new(
            self.caller.owner,
            self.placement.as_ref().map_or(PlacementOwner::None, SessionPlacement::owner_placement),
        )
    }

    pub fn owns(&self, owner: &ResourceOwner<Database>) -> bool {
        let current = self.placement.as_ref().map_or(PlacementOwner::None, SessionPlacement::owner_placement);
        owner.matches(self.caller.owner, &current)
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
            Some(SessionPlacement::Stateless { name, .. }) => {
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
        let state = self.state();
        let catalog = match &*state {
            FlightSessionState::Open { catalog, .. } => {
                catalog.as_ref().map(|selection| selection.name.as_str())
            }
            FlightSessionState::Closed if close => None,
            FlightSessionState::Closed => return Err(Status::not_found("session closed")),
        };
        let database = header.or_else(|| self.placed_database()).or(catalog).unwrap_or(rtdb_domain::names::DEFAULT_DATABASE);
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
        match &mut *self.state() {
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
    ) -> Result<Session, Status> {
        self.require_database(database, node)?;
        let identity = self.caller.principal.clone();
        let mut native = node.session(database, identity).map_err(status)?;
        native
            .state_mut()
            .set_application_name("RTDB Flight SQL")
            .map_err(status)?;
        native.state_mut().finish_opening();
        self.require_database(database, node)?;
        Ok(native)
    }

    pub fn connection(&self, database: &str, node: &Node) -> Result<Arc<ConnectionResource>, Status> {
        self.require_database(database, node)?;
        let mut state = self.state();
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
        let state = std::mem::replace(&mut *self.state(), FlightSessionState::Closed);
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
