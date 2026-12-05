use std::sync::{Arc, Mutex, atomic::{AtomicBool, Ordering}};
use bytes::Bytes;
use rtdb_auth::Principal;
use rtdb_budget::memory::MemoryReservation;
use rtdb_session::node_runtime::{Database, Node};
use rtdb_session::connection::NativeSessionService;
use rtdb_session::connection::NativeSession;
use rtdb_session::PreparedSql;
use tokio_util::sync::CancellationToken;
use tonic::Status;
use rtdb_native_api::flight::{error::status, wire::BoundParameters};
use rtdb_session::{connection::{ClientSessionBackend, ClientSessionError, ResourceOwner}, node_runtime::registry::Leased};

pub(crate) struct FlightNode;

impl ClientSessionBackend for FlightNode {
    type Attachment = Database;
    type Principal = Principal;
    type Connection = ConnectionResource;
    type Node = Node;
    type Native = NativeSession<NativeSessionService<Node>>;
    type Error = Status;

    fn attachment(node: &Node, database: &str) -> Option<Arc<Database>> {
        node.catalog().database(database).ok()
    }

    fn open(node: &Node, database: &str, principal: Arc<Principal>) -> Result<NativeSession<NativeSessionService<Node>>, Status> {
        let mut native = node.session(database, principal).map_err(status)?;
        native.state_mut().set_application_name("XTDB Flight SQL").map_err(status)?;
        Ok(native)
    }

    fn resource(native: NativeSession<NativeSessionService<Node>>) -> Arc<ConnectionResource> { ConnectionResource::new(native) }

    fn status(error: ClientSessionError) -> Status {
        match error {
            ClientSessionError::Closed => Status::not_found("session closed"),
            ClientSessionError::WrongDeployment => Status::permission_denied("This Flight SQL session belongs to another deployment"),
            ClientSessionError::PlacementChanged => placement_changed(),
            ClientSessionError::WrongStoreDrainDeployment => Status::permission_denied("This Store drain belongs to another deployment"),
        }
    }

    fn memory_error(error: rtdb_value::error::Anomaly) -> Status { status(error) }
}

pub(crate) struct ConnectionResource { pub native: tokio::sync::Mutex<NativeSession<NativeSessionService<Node>>>, pub cancellation: CancellationToken, closed: AtomicBool }
impl ConnectionResource {
    pub fn new(native: NativeSession<NativeSessionService<Node>>) -> Arc<Self> { let cancellation = native.state().cancellation().clone(); Arc::new(Self { native: tokio::sync::Mutex::new(native), cancellation, closed: AtomicBool::new(false) }) }
    pub async fn borrow(&self) -> Result<tokio::sync::MutexGuard<'_, NativeSession<NativeSessionService<Node>>>, Status> {
        let guard = self.cancellation.run_until_cancelled(self.native.lock()).await.ok_or_else(|| Status::not_found("connection closed"))?;
        if self.closed.load(Ordering::Acquire) { return Err(Status::not_found("connection closed")); } Ok(guard)
    }
}
impl Leased for ConnectionResource {
    fn close(&self) { self.closed.store(true, Ordering::Release); self.cancellation.cancel(); if let Ok(mut native) = self.native.try_lock() { native.state_mut().close(); } }
}
impl Drop for ConnectionResource { fn drop(&mut self) { self.native.get_mut().state_mut().close(); } }
pub(crate) struct TimedStoreSession {
    pub(crate) database_id: [u8; 16],
    #[cfg(feature = "multi")]
    pub(crate) clock: Arc<rtdb_cell::database_handle::timed_store::clock::CertifiedDecisionClock>,
}

pub(crate) fn placement_changed() -> Status { Status::unavailable("This node no longer holds the Flight SQL session's deployment") }

pub(crate) struct Transaction { pub owner: ResourceOwner<Database>, pub connection: Arc<ConnectionResource>, _reservation: Arc<MemoryReservation> }
impl Transaction { pub fn new(owner: ResourceOwner<Database>, connection: Arc<ConnectionResource>, reservation: Arc<MemoryReservation>) -> Self { Self { owner, connection, _reservation: reservation } } }
impl Leased for Transaction { fn close(&self) { self.connection.close(); } }
impl Drop for Transaction { fn drop(&mut self) { self.close(); } }
#[derive(Clone)]
pub(crate) enum PreparedScope { Session(String), Transaction(Bytes) }
pub(crate) struct Prepared { pub owner: ResourceOwner<Database>, pub sql: String, pub plan: Option<PreparedSql>, pub scope: PreparedScope, pub params: Mutex<Option<Arc<BoundParameters>>>, _reservation: Arc<MemoryReservation> }
impl Prepared { pub fn new(owner: ResourceOwner<Database>, sql: String, plan: Option<PreparedSql>, scope: PreparedScope, reservation: Arc<MemoryReservation>) -> Self { Self { owner, sql, plan, scope, params: Mutex::new(None), _reservation: reservation } } }
impl Leased for Prepared { fn close(&self) { *self.params.lock().expect("prepared parameters lock") = None; } }
