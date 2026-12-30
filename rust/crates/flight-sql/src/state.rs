use std::sync::{Arc, Mutex, Weak, atomic::{AtomicBool, Ordering}};
use bytes::Bytes;
use rtdb_budget::memory::MemoryReservation;
use rtdb_grpc::admission::ActorShare;
use rtdb_session::caller::CallerOwner;
use rtdb_session::node_runtime::{Database, registry::Leased};
use rtdb_session::{session::Session, settings::ToldSettings};
use rtdb_session::{HeldWatch, PreparedSql};
use tokio::sync::OwnedSemaphorePermit;
use tokio_util::sync::CancellationToken;
use tonic::Status;
use rtdb_grpc::flight::arrow::BoundParameters;
use crate::flight_step;

/// One leased handle's place among the service's leases and in its caller's share of them.
pub(crate) struct LeasePlace { _share: ActorShare, _permit: OwnedSemaphorePermit }

impl LeasePlace {
    pub(crate) fn new(share: ActorShare, permit: OwnedSemaphorePermit) -> Self {
        Self { _share: share, _permit: permit }
    }
}

pub(crate) struct ConnectionResource {
    native: tokio::sync::Mutex<Option<Session>>,
    watch: HeldWatch,
    pub cancellation: CancellationToken,
    closed: AtomicBool,
}

impl ConnectionResource {
    pub fn new(native: Session) -> Arc<Self> {
        let cancellation = native.state().cancellation().clone();
        let watch = native.state().held_watch();
        Arc::new(Self {
            native: tokio::sync::Mutex::new(Some(native)),
            watch,
            cancellation,
            closed: AtomicBool::new(false),
        })
    }

    pub async fn borrow(&self) -> Result<tokio::sync::MappedMutexGuard<'_, Session>, Status> {
        let guard = self
            .cancellation
            .run_until_cancelled(self.native.lock())
            .await
            .ok_or_else(|| Status::not_found("connection closed"))?;
        if self.closed.load(Ordering::Acquire) {
            return Err(Status::not_found("connection closed"));
        }
        let mut session = tokio::sync::MutexGuard::try_map(guard, Option::as_mut).map_err(|_| Status::not_found("connection closed"))?;
        session.state_mut().renew_work();
        Ok(session)
    }

    /// Starts one statement under this session's current `statement_timeout`.
    pub async fn begin_statement(&self) -> Result<rtdb_session::StatementTime, Status> {
        let mut session = self.borrow().await?;
        Ok(session.state_mut().begin_statement())
    }

    /// Tells whether the open transaction of the session keeps a read, also while a call uses the session.
    pub fn watch(&self) -> &HeldWatch { &self.watch }

    /// Judges the read an open transaction keeps. A call that uses the transaction is stopped once the read must go, and
    /// the next round lets it go.
    pub async fn judge_held_read(&self) {
        let Ok(mut native) = self.native.try_lock() else {
            if self.watch.judge().await.is_err() { self.watch.stop(); }
            return;
        };
        if let Some(session) = native.as_mut() {
            session.state_mut().judge_held_read().await;
        }
    }
}

impl Leased for ConnectionResource {
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.cancellation.cancel();
        if let Some(native) = self.native.try_lock().ok().and_then(|mut native| native.take()) {
            native.close();
        }
    }
}

impl Drop for ConnectionResource {
    fn drop(&mut self) {
        if let Some(native) = self.native.get_mut().take() {
            native.close();
        }
    }
}

pub(crate) fn placement_changed() -> Status {
    Status::unavailable("This node no longer holds the Flight SQL session's deployment")
}

pub(crate) enum PlacementOwner<D> {
    Catalog(Weak<D>),
    Stateless(rtdb_storage_encoding::coord::DatabaseId),
}

pub(crate) struct ResourceOwner<D> {
    principal: CallerOwner,
    placement: PlacementOwner<D>,
}

impl<D> ResourceOwner<D> {
    pub(crate) fn new(principal: CallerOwner, placement: PlacementOwner<D>) -> Self {
        Self { principal, placement }
    }

    pub(crate) fn matches(&self, principal: CallerOwner, placement: &PlacementOwner<D>) -> bool {
        let same_placement = match (&self.placement, placement) {
            (PlacementOwner::Catalog(expected), PlacementOwner::Catalog(actual)) => expected.ptr_eq(actual),
            (PlacementOwner::Stateless(expected), PlacementOwner::Stateless(actual)) => expected == actual,
            _ => false,
        };
        flight_step::resource_owner_matches(self.principal == principal, same_placement)
    }
}

pub(crate) struct Transaction {
    pub owner: ResourceOwner<Database>,
    pub connection: Arc<ConnectionResource>,
    /// The settings that it began with. What it changed is the client's session's once it commits.
    pub since: ToldSettings,
    _place: LeasePlace,
    _reservation: Arc<MemoryReservation>,
}

impl Transaction {
    pub fn new(
        owner: ResourceOwner<Database>,
        connection: Arc<ConnectionResource>,
        since: ToldSettings,
        place: LeasePlace,
        reservation: Arc<MemoryReservation>,
    ) -> Self {
        Self { owner, connection, since, _place: place, _reservation: reservation }
    }
}

impl Leased for Transaction {
    fn close(&self) { self.connection.close(); }
}

impl Drop for Transaction {
    fn drop(&mut self) { self.close(); }
}

#[derive(Clone)]
pub(crate) enum PreparedScope { Session(String), Transaction(Bytes) }

pub(crate) struct Prepared {
    pub owner: ResourceOwner<Database>,
    pub sql: String,
    pub plan: Option<PreparedSql>,
    pub scope: PreparedScope,
    params: Mutex<Option<Arc<BoundParameters>>>,
    _place: LeasePlace,
    _reservation: Arc<MemoryReservation>,
}

impl Prepared {
    pub fn new(
        owner: ResourceOwner<Database>,
        sql: String,
        plan: Option<PreparedSql>,
        scope: PreparedScope,
        place: LeasePlace,
        reservation: Arc<MemoryReservation>,
    ) -> Self {
        Self { owner, sql, plan, scope, params: Mutex::new(None), _place: place, _reservation: reservation }
    }

    /// The parameters change in one step, so the lock goes on after a panic under it.
    pub fn params(&self) -> std::sync::MutexGuard<'_, Option<Arc<BoundParameters>>> {
        self.params.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl Leased for Prepared {
    fn close(&self) { *self.params() = None; }
}
