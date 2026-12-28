//! Flight SQL client sessions and the pool-scoped `SessionStateKeyring` that seals their tickets
//! (`FlightSessionKeyring`).

use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use bijection_effects::Entropy;
use rtdb_auth::Principal;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_crypto::{keyed_message::{Keyed as _, Running as _}, symmetric::HmacSha256};
use rtdb_session::{connection::Caller, session::Session};
use rtdb_session::node_runtime::{Database, Node, registry::Leased};
use rtdb_session::portable::SessionStateKeyring;
use rtdb_value::error::Anomaly;
use tonic::Status;
use uuid::Uuid;
use zeroize::Zeroizing;

use rtdb_wire::grpc::anomaly as status;
use crate::flight_step::{self, RouteVerdict};
use crate::service::LeasePlace;
use crate::state::{ConnectionResource, PlacementOwner, ResourceOwner, placement_changed};

/// The node's pool-scoped session-state keyring (its `SessionHost`'s), which seals Flight SQL tickets, and the key
/// that fingerprints the credentials a session was authenticated with. Sessions are leased on one server and never
/// hand off, so the credential key is the server's own, drawn when it is built.
#[derive(Clone)]
pub struct FlightSessionKeyring {
    keyring: Arc<SessionStateKeyring>,
    credential_key: Arc<HmacSha256>,
}

impl FlightSessionKeyring {
    pub fn new(keyring: Arc<SessionStateKeyring>, entropy: &dyn Entropy) -> Result<Self, Anomaly> {
        let mut key = Zeroizing::new([0u8; 32]);
        entropy.fill_bytes(&mut *key).map_err(|_| rtdb_value::errors::entropy_failed())?;
        Ok(Self { keyring, credential_key: Arc::new(HmacSha256::new(key.as_slice())) })
    }

    pub fn keyring(&self) -> &SessionStateKeyring {
        &self.keyring
    }

    pub fn credential_mac(&self, raw: &str) -> [u8; 32] {
        let mut mac = self.credential_key.begin();
        mac.take(b"rtdb/flight-credential-mac/v1\0");
        mac.take(raw.as_bytes());
        mac.end()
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
        database_id: rtdb_storage_encoding::coord::DatabaseId,
    },
}

impl<D> SessionPlacement<D> {
    pub fn catalog(name: String, database: &Arc<D>) -> Self {
        Self::Catalog { name, attachment: Arc::downgrade(database) }
    }

    pub fn stateless(name: String, database_id: rtdb_storage_encoding::coord::DatabaseId) -> Self {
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

    pub fn stateless_database_id(&self) -> Option<rtdb_storage_encoding::coord::DatabaseId> {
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

enum FlightSessionState {
    Open(Option<(Arc<ConnectionResource>, Arc<MemoryReservation>)>),
    Closed,
}

/// Concrete Flight SQL client session (no `ClientSessionBackend` trait indirection).
///
/// It is bound to one database for its whole life and works in one native session, so its client has one set of settings. A
/// transaction has a native session of its own, which starts from those settings and gives back what it set when it commits.
pub(crate) struct FlightClientSession {
    pub id: String,
    pub caller: Arc<Caller<Principal>>,
    pub certificate: Option<[u8; 32]>,
    placement: SessionPlacement<Database>,
    forwarded: bool,
    state: Mutex<FlightSessionState>,
    _place: LeasePlace,
    _reservation: Arc<MemoryReservation>,
}

impl FlightClientSession {
    pub fn new(
        id: String,
        caller: Arc<Caller<Principal>>,
        certificate: Option<[u8; 32]>,
        placement: SessionPlacement<Database>,
        forwarded: bool,
        place: LeasePlace,
        reservation: Arc<MemoryReservation>,
    ) -> Self {
        Self {
            id,
            caller,
            certificate,
            placement,
            forwarded,
            state: Mutex::new(FlightSessionState::Open(None)),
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

    /// Whether the address of the login came by the proof of a forwarder.
    pub fn is_forwarded(&self) -> bool { self.forwarded }

    pub fn placed_database(&self) -> &str {
        self.placement.name()
    }

    pub fn is_stateless_placement(&self) -> bool {
        self.stateless_database_id().is_some()
    }

    pub fn stateless_database_id(&self) -> Option<rtdb_storage_encoding::coord::DatabaseId> {
        self.placement.stateless_database_id()
    }

    pub fn holds_attachment(&self, database: &Database) -> bool {
        self.placement
            .attachment()
            .is_some_and(|attachment| std::ptr::eq(attachment.as_ptr(), database))
    }

    pub fn owner(&self) -> ResourceOwner<Database> {
        ResourceOwner::new(
            self.caller.owner,
            self.placement.owner_placement(),
        )
    }

    pub fn owns(&self, owner: &ResourceOwner<Database>) -> bool {
        let current = self.placement.owner_placement();
        owner.matches(self.caller.owner, &current)
    }

    fn require_database(&self, database: &str, node: &Node) -> Result<Option<Arc<Database>>, Status> {
        if database != self.placed_database() {
            return Err(Status::permission_denied("This Flight SQL session belongs to another deployment"));
        }
        match &self.placement {
            SessionPlacement::Catalog { .. } => {
                let current = node.catalog().database(database).map_err(|_| placement_changed())?;
                if !self.holds_attachment(&current) {
                    return Err(placement_changed());
                }
                Ok(Some(current))
            }
            SessionPlacement::Stateless { .. } => Ok(None),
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
        let database = header.unwrap_or_else(|| self.placed_database());
        match flight_step::session_route_allowed(close, self.closed(), database == self.placed_database()) {
            RouteVerdict::SessionClosed => return Err(Status::not_found("session closed")),
            RouteVerdict::WrongDatabase => return Err(Status::permission_denied("This Flight SQL session belongs to another deployment")),
            RouteVerdict::Allowed => {}
        }
        let attachment = self.require_database(database, node)?;
        Ok((database.into(), attachment))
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
        let FlightSessionState::Open(connection) = &mut *state else {
            return Err(Status::not_found("session closed"));
        };
        if let Some((connection, _)) = connection {
            return Ok(Arc::clone(connection));
        }
        let charge = self.memory().reserve(database.len() + 512).map_err(status)?;
        let opened = ConnectionResource::new(self.open_native(database, node)?);
        *connection = Some((Arc::clone(&opened), charge));
        Ok(opened)
    }

    fn close_resources(&self) {
        let state = std::mem::replace(&mut *self.state(), FlightSessionState::Closed);
        if let FlightSessionState::Open(Some((connection, _))) = state {
            connection.close();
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
