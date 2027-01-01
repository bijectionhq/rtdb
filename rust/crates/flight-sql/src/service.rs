#[path = "service_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod service_w50_step;

use rtdb_session::node_runtime::registry::{Leased, Lookup, Registry, lease_duration};
use std::{pin::Pin, sync::{Arc, Mutex, MutexGuard, PoisonError}};
use arrow_flight::{self as flight, flight_service_server::FlightService, sql::{Any, Command, CommandStatementQuery, ProstMessageExt, TicketStatementQuery}};
use bytes::Bytes;
use futures::Stream;
use prost::{Message, encoding as protobuf};
use rtdb_auth::{Authenticator, Principal, Right};
use rtdb_grpc::origin::RequestOrigin;
use rtdb_session::node_runtime::Database;
use service_w50_step::Conflict;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_crypto::symmetric::same_secret;
use rtdb_session::{host::SessionHost, node_runtime::Node};
use bijection_effects::WallClock;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, Streaming, metadata::{AsciiMetadataValue, MetadataMap}};
use rtdb_database::serving::ServingAttachment;
use rtdb_grpc::flight::{FlightAnswer, arrow_error as arrow, unsupported};
use rtdb_grpc::status::{cancelled};
use rtdb_wire::grpc::anomaly as status;
use rtdb_grpc::flight::arrow as wire;
use rtdb_auth::bearer::BearerAdmission;
use rtdb_grpc::admission::{ActorShare, ActorShares, actor_shares};
use rtdb_grpc::login;
use rtdb_session::admission::ServiceAdmission;
use rtdb_session::caller::Caller;
use crate::drain_gate::{DrainGate, GateEntry};
use crate::service_step::{self, DatabaseCheck, ResponseCookieAction, SessionErrorKind, SessionTakeup};
use crate::{AnalyticalEndpointRouter, FORWARDED_PEER_HEADER, FlightPeerVerifier, FlightPorts, FlightTransport, StaticAnalyticalRouter, auth::{self, Authentication}, sessions::{FlightClientSession, SessionPlacement}, state::{ConnectionResource, LeasePlace, Prepared, PreparedScope, Transaction}, ticket::FlightReadHints};

pub(crate) const CLOSE_SESSION: &str = "CloseSession";

pub(crate) type Output<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;
pub(crate) type Answer = FlightAnswer<Output<flight::FlightData>>;

/// A snapshot of the Flight SQL service's calls, leased resources, and shutdown state.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ServerStatus {
    pub active_calls: usize,
    pub sessions: usize,
    pub transactions: usize,
    pub prepared_statements: usize,
    pub stopped: bool,
}
#[derive(Clone)]
pub(crate) struct Service(pub Arc<Inner>);
pub(crate) struct Inner {
    pub node: Node,
    pub transport: FlightTransport,
    pub forwarded_peer: Option<Arc<dyn FlightPeerVerifier>>,
    /// Capability-chain admission; absent when the listener has no trust roots, and a chain is refused.
    bearers: Option<BearerAdmission>,
    pub cancellation: CancellationToken,
    pub sessions: Registry<String, FlightClientSession>,
    pub transactions: Registry<Bytes, Transaction>,
    pub prepared: Registry<Bytes, Prepared>,
    pub(crate) auth: Authentication,
    pub(crate) limits: rtdb_grpc::admission::CallLimits,
    leases: Arc<Semaphore>,
    lease_shares: Arc<ActorShares>,
    analytical_memory: Option<Arc<MemoryBudget>>,
    analytical_router: Arc<dyn AnalyticalEndpointRouter>,
    pub(crate) calls: Calls,
}

/// The calls that the service let in, and the status that reports them. One step of the gate looks whether the service
/// still takes calls and counts the call, so a call that was logging in while the service stopped is waited for or
/// refused, and none begins after the service reported that it stopped.
pub(crate) struct Calls { gate: Mutex<DrainGate>, status: watch::Sender<ServerStatus> }
impl Calls {
    fn new(status: watch::Sender<ServerStatus>) -> Self { Self { gate: Mutex::new(DrainGate::default()), status } }
    /// Every step of the gate is whole, so it goes on after a panic under its lock.
    fn gate(&self) -> MutexGuard<'_, DrainGate> { self.gate.lock().unwrap_or_else(PoisonError::into_inner) }
    /// `None` once the service closes.
    fn enter(&self) -> Option<GateEntry> {
        let mut gate = self.gate();
        let entry = gate.admit()?;
        self.report(&gate);
        Some(entry)
    }
    fn leave(&self, entry: GateEntry) {
        let mut gate = self.gate();
        gate.leave(entry);
        self.report(&gate);
    }
    fn close(&self) { self.gate().close(); }
    /// Reports the count under the gate's lock, so that the reports keep the order of the changes.
    fn report(&self, gate: &DrainGate) {
        self.status.send_modify(|status| status.active_calls = service_step::active_calls_count_clamped(gate.inside()));
    }
    /// Waits until the closed service has no call left.
    pub(crate) async fn drained(&self) {
        let mut status = self.status.subscribe();
        loop {
            status.mark_unchanged();
            if self.gate().drained() { return; }
            // `self` holds the sender, and only the gate ends the wait.
            let _ = status.changed().await;
        }
    }
    pub(crate) fn report_stopped(&self) { self.status.send_modify(|status| status.stopped = true); }
}

/// Whether a call closes its session, which a closed session still admits.
#[derive(Clone, Copy)]
struct RouteAdmission {
    session_close: bool,
}

impl RouteAdmission {
    const ORDINARY: Self = Self { session_close: false };
    const SESSION_CLOSE: Self = Self { session_close: true };
}
pub(crate) struct Call {
    service: Service,
    pub session: Arc<FlightClientSession>,
    pub minted: bool,
    pub database: String,
    pub cancellation: CancellationToken,
    pub lane: rtdb_budget::traffic_lane::TrafficLane,
    /// The request's W3C `traceparent`, passed explicitly to the statements the call runs.
    pub trace_parent: Option<rtdb_observe::SpanContext>,
    admission: Arc<Admission>,
    _share: ActorShare,
    _lease: Option<AcquiredSession>,
    _active_call: Option<Arc<dyn Send + Sync>>,
    _reservation: Arc<MemoryReservation>,
    routed_delivery: bool,
}

type CallPlace = (ActorShare, Arc<Admission>, Arc<MemoryReservation>);

struct Admission { service: Service, entry: Option<GateEntry>, permit: Option<OwnedSemaphorePermit> }
impl Admission {
    fn new(service: Service, permit: OwnedSemaphorePermit) -> Result<Self, Status> {
        let entry = service.0.calls.enter().ok_or_else(cancelled)?;
        Ok(Self { service, entry: Some(entry), permit: Some(permit) })
    }
}
impl Drop for Admission {
    fn drop(&mut self) {
        self.permit.take();
        if let Some(entry) = self.entry.take() { self.service.0.calls.leave(entry); }
        self.service.publish();
    }
}
struct AcquiredSession { service: Service, session: Arc<FlightClientSession> }
impl Drop for AcquiredSession { fn drop(&mut self) { self.service.0.sessions.release(&self.session.id); self.service.publish(); } }
impl Drop for Call {
    fn drop(&mut self) { self.cancellation.cancel(); self._lease.take(); }
}
impl Call {
    pub(crate) fn hold_attachment(&mut self, database: &rtdb_session::node_runtime::Database) {
        if self._active_call.is_none() {
            self._active_call = self.service.0.node.hold_active_call(database).map(Arc::from);
        }
    }

    /// Include the origin's keeper witness on routed reads.
    pub(crate) async fn delivery_headers(&self) -> Result<MetadataMap, Status> {
        let mut headers = MetadataMap::new();
        self.write_headers(&mut headers)?;
        if self.routed_delivery {
            let attachment = self.service.0.node.catalog().database(&self.database)
                .map_err(|_| Status::unavailable("The Flight answer has no keeper witness to route"))?;
            let witness = attachment.placed().relay_witness().await.map_err(status)?;
            let wire = rtdb_database::delivery::relay_witness_header(&witness);
            headers.insert(rtdb_grpc::origin::DELEGATION_HEADER, header_value(wire)?);
        }
        Ok(headers)
    }

    pub fn response<T>(&self, value: T) -> Result<Response<T>, Status> {
        let mut response = Response::new(value);
        self.write_headers(response.metadata_mut())?;
        Ok(response)
    }
    fn write_headers(&self, headers: &mut MetadataMap) -> Result<(), Status> {
        let action = service_step::response_cookie_action(self.session.closed(), self.minted, self.session.caller.mac.is_some());
        write_session_headers(headers, action, &self.session.id)
    }
    pub fn memory(&self) -> &Arc<MemoryBudget> { self.session.memory() }
    pub fn reserve(&self, bytes: usize) -> Result<Arc<MemoryReservation>, Status> { self.memory().reserve(bytes).map_err(status) }
    pub(crate) fn request_reservation(&self) -> Arc<MemoryReservation> {
        Arc::clone(&self._reservation)
    }
    pub(crate) fn retain_request_bytes(&self, bytes: impl Into<Bytes>) -> Bytes {
        wire::retain(bytes, self.request_reservation())
    }

    pub async fn close_session(&self) {
        self.service.fence_session(&self.session);
        // Keep the closed session's identity through the normal idle bound.
        if self.minted {
            let _ = self.service.0.sessions.take(&self.session.id);
        }
    }
    pub fn error(&self, mut error: Status) -> Status {
        let _ = self.write_headers(error.metadata_mut());
        error
    }
}

fn header_value(value: String) -> Result<AsciiMetadataValue, Status> {
    AsciiMetadataValue::try_from(Bytes::from(value)).map_err(arrow)
}

fn write_session_headers(headers: &mut MetadataMap, action: ResponseCookieAction, id: &str) -> Result<(), Status> {
    let Some((expires, bears)) = service_step::session_header_facts(action) else { return Ok(()); };
    let bearer = if bears { Some(header_value(["Bearer ", id].concat())?) } else { None };
    let suffix = if expires { "; Max-Age=0" } else { "" };
    let cookie = header_value([auth::COOKIE, "=", id, suffix].concat())?;
    headers.insert("set-cookie", cookie);
    if let Some(bearer) = bearer { headers.insert("authorization", bearer); }
    Ok(())
}
impl Service {
    /// The Flight SQL service over `sessions`, the node's session host: its node serves the sessions, and its pool's
    /// keyring seals the service's tickets.
    pub fn new(sessions: SessionHost, auth: Arc<Authenticator>, transport: FlightTransport, ports: FlightPorts, clock: Arc<dyn WallClock>, cancellation: CancellationToken, status: watch::Sender<ServerStatus>) -> rtdb_value::error::Result<Self> {
        let node = sessions.node().clone();
        let authentication = Authentication::new(Arc::clone(&auth), Arc::clone(sessions.keyring()), Arc::clone(sessions.entropy()))?;
        let memory = Arc::clone(node.memory());
        let clock: Arc<dyn Fn() -> rtdb_value::timestamp::Timestamp + Send + Sync> = Arc::new(move || rtdb_value::timestamp::Timestamp(clock.now().as_micros()));
        let FlightPorts { forwarded_peer, bearers, analytical_router } = ports;
        let analytical_router = analytical_router.unwrap_or_else(|| {
            Arc::new(StaticAnalyticalRouter::new(transport.analytical.endpoints().to_vec()))
        });
        let analytical_memory = transport.analytical_memory_bytes().map(MemoryBudget::new);
        let limits = rtdb_grpc::admission::CallLimits::new(transport.maximum_concurrent_calls, &auth, bearers.is_some());
        let lease_shares = actor_shares(transport.maximum_leases, &auth, bearers.is_some());
        Ok(Self(Arc::new(Inner {
            sessions: Registry::new(clock.clone(), memory.clone()), transactions: Registry::new(clock.clone(), memory.clone()), prepared: Registry::new(clock, memory), auth: authentication, limits, leases: Arc::new(Semaphore::new(transport.maximum_leases)), lease_shares, analytical_memory, analytical_router, node, transport, forwarded_peer, bearers, cancellation, calls: Calls::new(status) })))
    }
    pub(crate) fn check_attachment(&self, call: &Call, database: &Arc<rtdb_session::node_runtime::Database>) -> Result<(), Status> {
        rtdb_session::check_attachment(&call.session.caller.principal, database, &self.0.node, &call.cancellation)
            .map_err(rtdb_wire::grpc::anomaly)
    }
    /// A place for one more session, transaction or prepared statement of `principal`, held until the handle is dropped.
    /// The memory budget alone would let one caller that never closes its handles take the node's whole memory.
    pub(crate) fn lease_place(&self, principal: &rtdb_auth::Principal) -> Result<LeasePlace, Status> {
        let share = self.0.lease_shares.take(principal.receipt_owner().into_bytes())
            .ok_or_else(|| Status::resource_exhausted("The caller's share of the Flight sessions, transactions and prepared statements is in use"))?;
        let permit = Arc::clone(&self.0.leases).try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("The Flight session, transaction and prepared statement limit is reached"))?;
        Ok(LeasePlace::new(share, permit))
    }
    pub fn memory(&self) -> &Arc<MemoryBudget> { self.0.node.memory() }
    pub(crate) fn is_stateless_analytical(&self) -> bool {
        service_step::is_stateless_analytical_effective(
            self.0.transport.is_stateless_analytical(),
            self.0.node.is_stateless_analytical(),
        )
    }
    pub(crate) fn require_writable(&self) -> Result<(), Status> {
        if self.is_stateless_analytical() {
            return Err(status(rtdb_value::error::Anomaly::from_code(
                rtdb_session::errors::READ_ONLY_TX,
                "Stateless analytical reader holds no writer tenure and refuses write statements",
            )));
        }
        Ok(())
    }
    /// Isolated analytical memory budget for parallel `DoGet` reads.
    pub(crate) fn analytical_memory(&self) -> Arc<MemoryBudget> {
        self.0.analytical_memory.clone().unwrap_or_else(|| self.memory().scope())
    }
    pub(crate) fn parallel_slice_count(&self) -> u32 {
        crate::flight_step::effective_parallel_slices(
            self.0.transport.analytical.parallel_slices(),
            self.0.analytical_router.eligible_count(),
        )
    }
    pub(crate) fn assign_slice_uris(
        &self,
        database_id: rtdb_storage_encoding::coord::DatabaseId,
        slice_count: u32,
    ) -> Vec<String> {
        self.0.analytical_router.assign_slice_uris(database_id, slice_count)
    }
    /// The largest request message the transport decodes.
    pub(crate) fn request_bytes(&self) -> usize {
        self.0.transport.maximum_message_bytes
    }
    pub(crate) fn ticket_binding<'a>(&'a self, call: &'a Call) -> crate::ticket::Binding<'a> {
        crate::ticket::Binding {
            keyring: self.0.auth.keyring.keyring(),
            session: &call.session.id,
            owner: call.session.caller.owner,
            principal_namespace: call.session.caller.principal.receipt_owner().into_bytes(),
        }
    }
    fn fence_session(&self, session: &FlightClientSession) {
        session.close();
    }
    fn retire_session(&self, session: &FlightClientSession) {
        self.fence_session(session);
        self.0.sessions.retire(&session.id);
    }
    pub fn sweep(&self) {
        self.0.sessions.sweep(); self.0.transactions.sweep(); self.0.prepared.sweep();
        self.publish();
    }
    /// The judgements that let go of the snapshot of every transaction whose read misses an erase that has run out,
    /// whether or not its client ever calls again.
    pub fn held_reads(&self) -> Vec<impl Future<Output = ()> + use<>> {
        self.0.transactions.live().into_iter()
            .map(|transaction| async move { transaction.connection.judge_held_read().await }).collect()
    }
    /// Lets no further call in, cancels those inside and closes the handles. A call that is inside can still open a
    /// session, so the driver closes again once the calls have drained.
    pub fn close(&self) {
        self.0.calls.close();
        self.0.cancellation.cancel();
        self.0.prepared.close(); self.0.transactions.close(); self.0.sessions.close();
        self.publish();
    }
    pub fn publish(&self) {
        let counts = (self.0.sessions.len(), self.0.transactions.len(), self.0.prepared.len());
        self.0.calls.status.send_if_modified(|status| {
            let changed = service_step::status_counts_changed(
                status.sessions, status.transactions, status.prepared_statements,
                counts.0, counts.1, counts.2,
            );
            (status.sessions, status.transactions, status.prepared_statements) = counts;
            changed
        });
    }
    pub async fn call<T>(&self, request: &Request<T>, body_bytes: usize) -> Result<Call, Status> {
        self.admit_call(request, body_bytes, RouteAdmission::ORDINARY).await
    }
    async fn admit_call<T>(&self, request: &Request<T>, body_bytes: usize, route: RouteAdmission) -> Result<Call, Status> {
        let lane = self.call_lane(request)?;
        let (pending, call_bytes) = pending_call(request, body_bytes)?;
        let requested_database = crate::config::single_ascii_header(
            request.metadata(), rtdb_wire::grpc::DATABASE_HEADER, crate::errors::INVALID_HEADER,
        )?;
        let credentials = login::Credentials::parse(request.metadata().as_ref())?;
        let forwarded_peer = crate::config::single_ascii_header(
            request.metadata(), FORWARDED_PEER_HEADER, crate::errors::INVALID_HEADER,
        )?;
        let routed_delivery = routed_delivery(request)?;
        let id = session_id(&credentials, auth::cookie(request), forwarded_peer.is_some())?;
        let (lease, minted, place) = if let Some(id) = id {
            let (lease, place) = self.resume_session(request, id, &credentials, route, call_bytes).await?;
            (lease, false, place)
        } else {
            let (lease, place) = self.new_session(request, &credentials, requested_database, forwarded_peer, call_bytes).await?;
            (lease, true, place)
        };
        let session = Arc::clone(&lease.session);
        let (share, admission, reservation) = place;
        pending.identified();
        // From here the caller's own memory pays for the message.
        if let Some(arrived) = request.extensions().get::<rtdb_grpc::request_body::DecodeMemory>() { arrived.release(); }
        let (database, attachment) = self.call_database(&session, requested_database, route).await?;
        let active_call = attachment.as_deref().and_then(|attachment| self.0.node.hold_active_call(attachment)).map(Arc::from);
        let call = Call { service: self.clone(), session, minted, database, cancellation: self.0.cancellation.child_token(),
            lane, trace_parent: request_trace(request), admission, _share: share, _lease: Some(lease), _active_call: active_call, _reservation: reservation,
            routed_delivery };
        self.publish(); Ok(call)
    }

    fn call_lane<T>(&self, request: &Request<T>) -> Result<rtdb_budget::traffic_lane::TrafficLane, Status> {
        if self.0.cancellation.is_cancelled() { return Err(cancelled()); }
        crate::config::refuse_unknown_headers(request.metadata()).map_err(status)?;
        let lane = rtdb_grpc::traffic_lane::parse(request.metadata()).map_err(Status::invalid_argument)?;
        let transport = request.extensions().get::<RequestOrigin>();
        if transport.is_some_and(|transport| transport.relayed) {
            return Err(Status::permission_denied("The peer relay serves only gRPC writer calls"));
        }
        Ok(lane)
    }

    fn place_call(&self, principal: &Principal, call_bytes: usize) -> Result<CallPlace, Status> {
        let share = self.0.limits.share(principal)?;
        let permit = self.0.limits.place()?;
        let admission = Arc::new(Admission::new(self.clone(), permit)?);
        Ok((share, admission, self.memory().reserve(call_bytes).map_err(status)?))
    }

    async fn resume_session<T>(
        &self, request: &Request<T>, id: &str, credentials: &login::Credentials<'_>, route: RouteAdmission, call_bytes: usize,
    ) -> Result<(AcquiredSession, CallPlace), Status> {
        let bearer = credentials.bearer().is_some();
        let session = self.leased_session(id, bearer)?;
        let lease = AcquiredSession { service: self.clone(), session: Arc::clone(&session) };
        self.check_session(request, &session, credentials, route, bearer)?;
        let place = self.place_call(&session.caller.principal, call_bytes)?;
        let verified = self.0.cancellation.run_until_cancelled(session.caller.principal.revalidate(self.0.node.now())).await.ok_or_else(cancelled)?;
        if let Err(error) = verified {
            if service_step::session_retire_on_revalidate_error(error.category().leaves_unjudged()) { self.retire_session(&session); }
            return Err(login::auth_error(error));
        }
        Ok((lease, place))
    }

    fn leased_session(&self, id: &str, bearer: bool) -> Result<Arc<FlightClientSession>, Status> {
        match self.0.sessions.lookup(&id.to_owned(), true) {
            Lookup::Found(session) => Ok(session),
            Lookup::Expired(after) => Err(session_error(bearer, format!("session expired after {} idle", lease_duration(after)))),
            Lookup::Unknown => Err(session_error(bearer, "unknown session")),
        }
    }

    fn check_session<T>(
        &self, request: &Request<T>, session: &FlightClientSession, credentials: &login::Credentials<'_>, route: RouteAdmission, bearer: bool,
    ) -> Result<(), Status> {
        let transport = request.extensions().get::<RequestOrigin>();
        let same_certificate = session.certificate.map(|key| transport.and_then(|origin| origin.proof.key()) == Some(key));
        match service_step::session_takeup(same_certificate, session.closed(), route.session_close) {
            SessionTakeup::OtherCertificate => return Err(login::unauthenticated("Session requires its original client certificate")),
            SessionTakeup::Closed => return Err(session_error(bearer, "session closed")),
            SessionTakeup::Admitted => {}
        }
        // The rules can name addresses, so whoever takes the session up is judged from where it stands. The forwarder of a proved
        // address proves it once, so the address of a later call through it is not known.
        let peer = if session.is_forwarded() { None } else {
            transport.and_then(|transport| transport.remote).or_else(|| request.remote_addr()).map(|address| address.ip().to_string())
        };
        self.0.auth.authenticator.admits_from(&session.caller.principal, peer.as_deref()).map_err(login::auth_error)?;
        self.check_credentials(session, credentials)
    }

    /// Credentials beside the name of a session must be those that it was opened with.
    fn check_credentials(&self, session: &FlightClientSession, credentials: &login::Credentials<'_>) -> Result<(), Status> {
        if let Some(raw) = credentials.raw() {
            let same = session.caller.mac.map(|mac| same_secret(&mac, &self.0.auth.keyring.credential_mac(raw)));
            if !service_step::credential_accepted(same) {
                return Err(login::unauthenticated("these credentials aren't the ones the session was authenticated with"));
            }
        }
        Ok(())
    }

    async fn new_session<T>(
        &self, request: &Request<T>, credentials: &login::Credentials<'_>, requested_database: Option<&str>,
        forwarded_peer: Option<&str>, call_bytes: usize,
    ) -> Result<(AcquiredSession, CallPlace), Status> {
        let transport = request.extensions().get::<RequestOrigin>();
        let remote = transport.and_then(|transport| transport.remote).or_else(|| request.remote_addr());
        let (peer, verified_attachment) = self.login_peer(remote, requested_database, forwarded_peer)?;
        let logging_in = self.login_caller(transport, credentials, peer.as_deref());
        let caller = self.0.cancellation.run_until_cancelled(self.0.limits.logins().run(remote, logging_in))
            .await.ok_or_else(cancelled)??;
        let place = self.place_call(&caller.principal, call_bytes)?;
        let placement = self.session_placement(&caller, requested_database, verified_attachment).await?;
        let capacity = service_step::session_memory_capacity(placement.name().len())
            .ok_or_else(|| Status::resource_exhausted("Flight session memory capacity overflow"))?;
        let session_id = format!("session-{}", self.0.auth.unguessable()?);
        let certificate = if matches!(credentials, login::Credentials::None) {
            transport.and_then(|origin| origin.proof.key())
        } else { None };
        let session = Arc::new(FlightClientSession::new(session_id, Arc::clone(&caller), certificate,
            placement, forwarded_peer.is_some(), self.lease_place(&caller.principal)?,
            self.memory().reserve(capacity).map_err(status)?));
        self.0.sessions.insert(session.id.clone(), Arc::clone(&session), self.0.transport.session_idle_timeout,
            self.0.transport.session_unclaimed_timeout, true, session.id.len()).map_err(status)?;
        Ok((AcquiredSession { service: self.clone(), session }, place))
    }

    fn login_peer(
        &self, remote: Option<std::net::SocketAddr>, requested_database: Option<&str>,
        forwarded_peer: Option<&str>,
    ) -> Result<(Option<String>, Option<Arc<Database>>), Status> {
        let catalog = self.0.node.catalog();
        let Some(proof) = forwarded_peer else {
            return Ok((remote.map(|address| address.ip().to_string()), None));
        };
        let verifier = self.0.forwarded_peer.as_ref()
            .ok_or_else(|| login::unauthenticated("This listener does not accept forwarded peers"))?;
        let invalid_peer = || login::unauthenticated("Invalid forwarded peer proof");
        let attachment = catalog.database(placed_name(requested_database)?).map_err(|_| invalid_peer())?;
        let peer = verifier.verify(proof, &attachment).map_err(|_| invalid_peer())?;
        Ok((Some(peer.to_string()), Some(attachment)))
    }

    async fn login_caller(
        &self, transport: Option<&RequestOrigin>, credentials: &login::Credentials<'_>, peer: Option<&str>,
    ) -> Result<Arc<Caller<Principal>>, Status> {
        let (listener, proof) = transport.map(|origin| (origin.listener, origin.proof)).unwrap_or_default();
        match credentials {
            login::Credentials::Bearer(token) => {
                listener.require_secret_transport().map_err(login::auth_error)?;
                let verifier = self.0.bearers.as_ref().ok_or_else(|| login::unauthenticated("No database issuer configured"))?;
                let principal = verifier.admit(token.as_bytes(), self.0.node.clock().now()).await.map_err(login::auth_error)?;
                Ok(Arc::new(Caller { owner: self.0.auth.draw_owner()?, principal, mac: None }))
            }
            _ => self.0.auth.authenticate(listener, proof, credentials, peer).await,
        }
    }

    async fn session_placement(
        &self, caller: &Caller<Principal>, requested_database: Option<&str>, verified_attachment: Option<Arc<Database>>,
    ) -> Result<SessionPlacement<Database>, Status> {
        if let Some(placement) = self.stateless_placement(caller, requested_database, verified_attachment.is_some()).await? {
            return Ok(placement);
        }
        let name = placed_name(requested_database)?;
        let attachment = ServiceAdmission::new(self.0.node.clone())
            .resolve_and_check(&caller.principal, name, Right::Read, &self.0.cancellation)
            .map_err(status)?;
        if verified_attachment.is_some_and(|verified| !Arc::ptr_eq(&verified, &attachment)) {
            return Err(login::unauthenticated("Invalid forwarded peer proof"));
        }
        Ok(SessionPlacement::catalog(attachment.name().into(), &attachment))
    }

    /// The placement of a session whose database only the analytical port can open. None where the catalog places it.
    async fn stateless_placement(
        &self, caller: &Caller<Principal>, requested_database: Option<&str>, verified: bool,
    ) -> Result<Option<SessionPlacement<Database>>, Status> {
        let stateless = self.is_stateless_analytical();
        if !service_step::asks_stateless_port(stateless, verified) { return Ok(None); }
        let name = placed_name(requested_database)?;
        let missing = self.0.node.catalog().database(name).is_err();
        let port = service_step::stateless_port(stateless, verified, missing, self.0.node.stateless_analytical());
        let Some(port) = port else { return Ok(None) };
        let grant = port.admit_database(name, &caller.principal, &self.0.cancellation).await.map_err(status)?;
        Ok(Some(SessionPlacement::stateless(name.into(), grant.database_id)))
    }

    async fn call_database(
        &self, session: &FlightClientSession, requested_database: Option<&str>, route: RouteAdmission,
    ) -> Result<(String, Option<Arc<Database>>), Status> {
        let (database, attachment) = if route.session_close {
            session.resolve_close_route(requested_database, &self.0.node)?
        } else {
            session.resolve_database(requested_database, &self.0.node)?
        };
        match service_step::database_check(attachment.as_ref(), route.session_close, session.stateless_database_id()) {
            DatabaseCheck::Membership(attachment) => {
                attachment.serving().placed().authorize_provisioned(session.caller.principal.tenant_member()).map_err(status)?;
            }
            DatabaseCheck::Grant(expected) => self.check_grant(session, &database, expected).await?,
            DatabaseCheck::Settled => {}
        }
        Ok((database, attachment))
    }

    /// Asks the analytical port again for the grant of a stateless session, which must still name the database of its login.
    async fn check_grant(
        &self, session: &FlightClientSession, database: &str, expected: rtdb_storage_encoding::coord::DatabaseId,
    ) -> Result<(), Status> {
        let port = self.0.node.stateless_analytical().ok_or_else(crate::state::placement_changed)?;
        let grant = port.admit_database(database, &session.caller.principal, &self.0.cancellation).await.map_err(status)?;
        if grant.database_id != expected { return Err(crate::state::placement_changed()); }
        Ok(())
    }

    /// A stateless placement holds no transaction, so a statement that names one is refused where the service takes no write.
    fn check_statement_transaction(&self, call: &Call, transaction: Option<&Bytes>) -> Result<(), Status> {
        if service_step::stateless_tx_refused(call.session.is_stateless_placement(), transaction.is_some()) { self.require_writable()?; }
        Ok(())
    }

    async fn statement_endpoints(
        &self, call: &Call, command: &CommandStatementQuery, hints: &FlightReadHints,
    ) -> Result<(wire::OwnedSchema, Vec<flight::FlightEndpoint>), Status> {
        let transaction = command.transaction_id.as_ref();
        self.check_statement_transaction(call, transaction)?;
        if call.session.is_stateless_placement() {
            return rtdb_budget::future::boxed(|| self.stateless_query_endpoints(call, &command.query, None, None, hints)).await;
        }
        let connection = self.tx_or_session(call, transaction).await?;
        rtdb_budget::future::boxed(|| self.query_endpoints(call, connection, transaction, &command.query, None, None, hints)).await
    }

    async fn prepared_endpoints(
        &self, call: &Call, handle: &Bytes, hints: &FlightReadHints,
    ) -> Result<(wire::OwnedSchema, Vec<flight::FlightEndpoint>), Status> {
        let prepared = self.prepared(call, handle)?;
        let params = prepared.params().clone();
        if call.session.is_stateless_placement() {
            return rtdb_budget::future::boxed(|| self.stateless_query_endpoints(call, &prepared.sql, prepared.plan.as_ref(), params, hints)).await;
        }
        let connection = self.scoped(call, &prepared.scope).await?;
        let transaction = match &prepared.scope { PreparedScope::Transaction(handle) => Some(handle), PreparedScope::Session(_) => None };
        rtdb_budget::future::boxed(|| self.query_endpoints(call, connection, transaction, &prepared.sql, prepared.plan.as_ref(), params, hints)).await
    }

    async fn statement_schema(
        &self, call: &Call, command: &CommandStatementQuery, hints: &FlightReadHints,
    ) -> Result<wire::OwnedSchema, Status> {
        let transaction = command.transaction_id.as_ref();
        self.check_statement_transaction(call, transaction)?;
        if call.session.is_stateless_placement() {
            return Ok(self.describe_stateless(call, &command.query, hints).await?.0);
        }
        let connection = self.tx_or_session(call, transaction).await?;
        Ok(self.describe(connection, &command.query, hints).await?.0)
    }

    async fn prepared_schema(&self, call: &Call, handle: &Bytes, hints: &FlightReadHints) -> Result<wire::OwnedSchema, Status> {
        let prepared = self.prepared(call, handle)?;
        if call.session.is_stateless_placement() {
            return self.describe_prepared_stateless(call, &prepared.sql, hints).await;
        }
        let connection = self.scoped(call, &prepared.scope).await?;
        self.describe_prepared(connection, &prepared.sql, hints).await
    }

    fn metadata_flight_info(&self, command: Command) -> Result<(wire::OwnedSchema, Vec<flight::FlightEndpoint>), Status> {
        let schema = self.metadata_schema(&command)?;
        let ticket: Bytes = command.into_any().encode_to_vec().into();
        Ok((schema, vec![flight::FlightEndpoint { ticket: Some(flight::Ticket { ticket }), ..Default::default() }]))
    }

    pub async fn connection(&self, call: &Call, database: &str) -> Result<Arc<ConnectionResource>, Status> {
        call.session.connection(database, &self.0.node)
    }
    pub fn transaction(&self, call: &Call, handle: &Bytes) -> Result<Arc<Transaction>, Status> {
        let value = found(self.0.transactions.lookup(handle, false), "transaction")?;
        if !call.session.owns(&value.owner) { return Err(Status::not_found("unknown transaction")); } Ok(value)
    }
    pub fn prepared(&self, call: &Call, handle: &Bytes) -> Result<Arc<Prepared>, Status> {
        let value = found(self.0.prepared.lookup(handle, false), "prepared statement")?;
        if !call.session.owns(&value.owner) { return Err(Status::not_found("unknown prepared statement")); } Ok(value)
    }
    pub async fn scoped(&self, call: &Call, scope: &PreparedScope) -> Result<Arc<ConnectionResource>, Status> {
        match scope { PreparedScope::Session(database) => self.connection(call, database).await, PreparedScope::Transaction(handle) => Ok(Arc::clone(&self.transaction(call, handle)?.connection)) }
    }
    pub async fn tx_or_session(&self, call: &Call, transaction: Option<&Bytes>) -> Result<Arc<ConnectionResource>, Status> {
        match transaction { Some(handle) => Ok(Arc::clone(&self.transaction(call, handle)?.connection)), None => self.connection(call, &call.database).await }
    }
}
pub(crate) fn found<V>(value: Lookup<V>, what: &str) -> Result<Arc<V>, Status> { match value { Lookup::Found(value) => Ok(value), Lookup::Expired(after) => Err(Status::not_found(format!("{what} expired after {} idle", lease_duration(after)))), Lookup::Unknown => Err(Status::not_found(format!("unknown {what}"))) } }
fn request_trace<T>(request: &Request<T>) -> Option<rtdb_observe::SpanContext> {
    request.metadata().get("traceparent")
        .and_then(|value| value.to_str().ok()).and_then(rtdb_observe::parse_traceparent)
}

/// The admission that the transport left on the request, and the bytes that the call is charged with.
fn pending_call<T>(request: &Request<T>, body_bytes: usize) -> Result<(&rtdb_grpc::admission::PendingCall, usize), Status> {
    let pending = request.extensions().get::<rtdb_grpc::admission::PendingCall>()
        .ok_or_else(|| Status::internal("Flight request arrived without admission"))?;
    Ok((pending, wire::add(pending.header_bytes, wire::mul(body_bytes, 32)?)?))
}

fn routed_delivery<T>(request: &Request<T>) -> Result<bool, Status> {
    use rtdb_grpc::origin::DelegationMode;
    let delegation = rtdb_grpc::origin::parse_delegation_with(request.metadata().as_ref(), crate::errors::INVALID_HEADER)?;
    Ok(service_step::routed_delivery_enabled(
        delegation == Some(DelegationMode::IsolatedWatch),
        delegation == Some(DelegationMode::Forward),
    ))
}

fn session_id<'a>(credentials: &'a login::Credentials<'_>, cookie: Option<&'a str>, forwarded: bool) -> Result<Option<&'a str>, Status> {
    let named = credentials.bearer();
    let (kind, bearer) = service_w50_step::claimed(named, named.is_some_and(|id| id.starts_with("session-")));
    let mismatch = cookie.zip(bearer).is_some_and(|(cookie, bearer)| !same_secret(cookie.as_bytes(), bearer.as_bytes()));
    match service_w50_step::conflict(kind, cookie.is_some(), mismatch, forwarded) {
        Some(found) => Err(conflict_error(found)),
        None => Ok(bearer.or(cookie)),
    }
}

fn conflict_error(conflict: Conflict) -> Status {
    match conflict {
        Conflict::Ambiguous => login::unauthenticated("Ambiguous session credentials"),
        Conflict::Mismatch => login::unauthenticated("the session cookie and bearer token name different sessions"),
        Conflict::Forwarded => login::unauthenticated("Forwarded peer proof is for a new session"),
    }
}

fn placed_name(requested_database: Option<&str>) -> Result<&str, Status> {
    requested_database.filter(|name| !name.is_empty())
        .ok_or_else(|| Status::invalid_argument(format!("A placed Flight SQL session requires {}", rtdb_wire::grpc::DATABASE_HEADER)))
}

fn session_error(bearer: bool, message: impl Into<String>) -> Status {
    match service_step::session_error_kind(bearer) {
        SessionErrorKind::Unauthenticated => Status::unauthenticated(message),
        SessionErrorKind::NotFound => Status::not_found(message),
    }
}

/// Keep both layers of byte-bearing SQL commands on the caller's funded buffer.
/// Arrow's general conversion decodes the inner message through a slice and copies each handle.
pub(crate) fn command(bytes: Bytes) -> Result<Command, Status> {
    use arrow_flight::sql::{CommandPreparedStatementQuery, CommandPreparedStatementUpdate, CommandStatementIngest, CommandStatementUpdate};

    let envelope = Any::decode(bytes).map_err(arrow)?;
    if envelope.is::<TicketStatementQuery>() {
        decode_value(envelope.value).map(Command::TicketStatementQuery)
    } else if envelope.is::<CommandStatementQuery>() {
        decode_value(envelope.value).map(Command::CommandStatementQuery)
    } else if envelope.is::<CommandPreparedStatementQuery>() {
        decode_value(envelope.value).map(Command::CommandPreparedStatementQuery)
    } else if envelope.is::<CommandStatementUpdate>() {
        decode_value(envelope.value).map(Command::CommandStatementUpdate)
    } else if envelope.is::<CommandPreparedStatementUpdate>() {
        decode_value(envelope.value).map(Command::CommandPreparedStatementUpdate)
    } else if envelope.is::<CommandStatementIngest>() {
        decode_value(envelope.value).map(Command::CommandStatementIngest)
    } else {
        Command::try_from(envelope).map_err(arrow)
    }
}

pub(crate) fn decode_value<M: ProstMessageExt>(bytes: Bytes) -> Result<M, Status> {
    M::decode(bytes).map_err(|error| arrow(arrow_schema::ArrowError::ParseError(format!("Unable to decode Any value: {error}"))))
}

pub(crate) fn result_stream<T: Send + 'static>(
    call: Call, values: impl Iterator<Item = Result<T, Status>> + Send + 'static,
) -> Result<Response<Output<T>>, Status> {
    let response = call.response(())?;
    let stream: Output<T> = Box::pin(short_replies(call, values));
    Ok(response.map(|()| stream))
}

/// Hold admission through the last reply and release it on exhaustion or cancellation.
/// These replies carry no database rows and stop at the first refusal.
fn short_replies<C, T>(call: C, values: impl Iterator<Item = Result<T, Status>>) -> impl Stream<Item = Result<T, Status>> {
    let mut held = Some((call, values));
    let mut stopped = false;
    futures::stream::iter(std::iter::from_fn(move || {
        let (_, values) = held.as_mut()?;
        let next = if stopped { None } else { values.next() };
        match service_step::next_reply(stopped, next) {
            Some((value, stop)) => { stopped = stop; Some(value) }
            None => { held = None; None }
        }
    }))
}

#[tonic::async_trait]
impl FlightService for Service {
    type HandshakeStream = Output<flight::HandshakeResponse>;
    type ListFlightsStream = Output<flight::FlightInfo>;
    type DoGetStream = Answer;
    type DoPutStream = Output<flight::PutResult>;
    type DoActionStream = Output<flight::Result>;
    type ListActionsStream = Output<flight::ActionType>;
    type DoExchangeStream = Output<flight::FlightData>;
    async fn handshake(&self, request: Request<Streaming<flight::HandshakeRequest>>) -> Result<Response<Self::HandshakeStream>, Status> {
        let call = self.admit_call(&request, 0, RouteAdmission::ORDINARY).await?;
        result_stream(call, std::iter::empty())
    }
    async fn list_flights(&self, request: Request<flight::Criteria>) -> Result<Response<Self::ListFlightsStream>, Status> { let call = self.call(&request, request.get_ref().encoded_len()).await?; Err(call.error(unsupported())) }
    async fn poll_flight_info(&self, request: Request<flight::FlightDescriptor>) -> Result<Response<flight::PollInfo>, Status> { let call = self.call(&request, request.get_ref().encoded_len()).await?; Err(call.error(unsupported())) }
    async fn do_exchange(&self, request: Request<Streaming<flight::FlightData>>) -> Result<Response<Self::DoExchangeStream>, Status> {
        let call = self.call(&request, 0).await?;
        Err(call.error(unsupported()))
    }
    async fn list_actions(&self, request: Request<flight::Empty>) -> Result<Response<Self::ListActionsStream>, Status> {
        let call = self.call(&request, 0).await?;
        let actions = ["BeginSavepoint", "BeginTransaction", "CreatePreparedStatement", "ClosePreparedStatement", "CreatePreparedSubstraitPlan", "CancelQuery", "EndSavepoint", "EndTransaction"];
        result_stream(call, actions.into_iter()
            .map(|name| Ok(flight::ActionType { r#type: name.into(), description: name.into() })))
    }
    async fn get_flight_info(&self, request: Request<flight::FlightDescriptor>) -> Result<Response<flight::FlightInfo>, Status> {
        let call = self.call(&request, request.get_ref().encoded_len()).await?;
        let hints = FlightReadHints::from_metadata(request.metadata()).map_err(|error| call.error(error))?;
        let descriptor = request.into_inner();
        let cmd = command(descriptor.cmd.clone()).map_err(|error| call.error(error))?;
        let work = async {
            let (schema, endpoints) = match cmd {
                Command::CommandStatementQuery(command) => self.statement_endpoints(&call, &command, &hints).await?,
                Command::CommandPreparedStatementQuery(command) => self.prepared_endpoints(&call, &command.prepared_statement_handle, &hints).await?,
                command => self.metadata_flight_info(command)?,
            };
            Ok::<_, Status>(flight::FlightInfo { schema: wire::schema_message(&schema, self.memory())?, flight_descriptor: Some(descriptor), endpoint: endpoints, total_records: -1, total_bytes: -1, ordered: false, app_metadata: Bytes::new() })
        };
        let mut result = call.cancellation.run_until_cancelled(work).await.ok_or_else(cancelled).and_then(|r| r).map_err(|e| call.error(e))?;
        result.schema = wire::retain(result.schema, Arc::clone(&call._reservation)); call.response(result)
    }
    async fn get_schema(&self, request: Request<flight::FlightDescriptor>) -> Result<Response<flight::SchemaResult>, Status> {
        let call = self.call(&request, request.get_ref().encoded_len()).await?;
        let hints = FlightReadHints::from_metadata(request.metadata()).map_err(|error| call.error(error))?;
        let command = command(request.into_inner().cmd).map_err(|error| call.error(error))?;
        let work = async {
            let schema = match command {
                Command::CommandStatementQuery(command) => self.statement_schema(&call, &command, &hints).await?,
                Command::CommandPreparedStatementQuery(command) => self.prepared_schema(&call, &command.prepared_statement_handle, &hints).await?,
                command => self.metadata_schema(&command)?,
            };
            Ok::<_, Status>(flight::SchemaResult { schema: wire::schema_message(&schema, self.memory())? })
        };
        let result = call.cancellation.run_until_cancelled(work).await.ok_or_else(cancelled).and_then(|result| result).map_err(|error| call.error(error))?; call.response(result)
    }
    async fn do_get(&self, request: Request<flight::Ticket>) -> Result<Response<Self::DoGetStream>, Status> {
        let call = self.call(&request, request.get_ref().encoded_len()).await?;
        let command = command(request.into_inner().ticket).map_err(|error| call.error(error))?;
        match command {
            Command::TicketStatementQuery(ticket) => rtdb_budget::future::boxed(|| self.query_stream(call, ticket.statement_handle)).await,
            command => Ok(self.metadata_stream(call, command).await?
                .map(|stream| Answer::new(stream, Arc::clone(self.memory())))),
        }
    }
    async fn do_put(&self, request: Request<Streaming<flight::FlightData>>) -> Result<Response<Self::DoPutStream>, Status> {
        let call = self.call(&request, 0).await?;
        let hints = FlightReadHints::from_metadata(request.metadata()).map_err(|error| call.error(error))?;
        rtdb_budget::future::boxed(|| self.upload(call, hints, request.into_inner())).await
    }
    async fn do_action(&self, request: Request<flight::Action>) -> Result<Response<Self::DoActionStream>, Status> {
        let name = request.get_ref().r#type.as_str();
        let route = if name == CLOSE_SESSION { RouteAdmission::SESSION_CLOSE } else { RouteAdmission::ORDINARY };
        let call = rtdb_budget::future::boxed(|| self.admit_call(&request, request.get_ref().encoded_len(), route)).await?;
        rtdb_budget::future::boxed(|| self.action(call, request.into_inner())).await
    }
}

/// The handle is one tag followed by the sealed body, both written directly into TicketStatementQuery.
pub(crate) fn query_ticket(tag: u8, body: &[u8], memory: &Arc<MemoryBudget>) -> Result<Bytes, Status> {
    let handle_len = wire::add(1, body.len())?;
    let value_len = field_bound(1, handle_len)?;
    write_envelope(TicketStatementQuery::type_url(), value_len, memory, 0, |bytes| {
        protobuf::encode_key(1, protobuf::WireType::LengthDelimited, bytes);
        protobuf::encode_varint(handle_len as u64, bytes);
        bytes.push(tag);
        bytes.extend_from_slice(body);
        Ok(())
    })
}

pub(crate) fn encode_any(
    type_url: &'static str, value: &impl Message, memory: &Arc<MemoryBudget>, working_bytes: usize,
) -> Result<Bytes, Status> {
    write_envelope(type_url, value.encoded_len(), memory, working_bytes, |bytes| {
        value.encode(bytes).map_err(|error| Status::internal(error.to_string()))
    })
}

fn field_bound(number: u32, length: usize) -> Result<usize, Status> {
    service_step::query_ticket_value_bound(length, protobuf::key_len(number), protobuf::length_delimiter_len(length))
        .ok_or_else(|| Status::resource_exhausted("Flight ticket size overflow"))
}

/// Write the inner protobuf directly into its final Any envelope.
/// The caller admits the working set, then only the finished envelope stays funded.
fn write_envelope(
    type_url: &'static str, value_len: usize, memory: &Arc<MemoryBudget>, working_bytes: usize,
    write_value: impl FnOnce(&mut Vec<u8>) -> Result<(), Status>,
) -> Result<Bytes, Status> {
    let type_url = Bytes::from_static(type_url.as_bytes());
    let type_len = protobuf::bytes::encoded_len(1, &type_url);
    let value_bound = field_bound(2, value_len)?;
    let (bound, charge_bytes) = service_step::query_ticket_charge_bytes(type_len, value_bound)
        .ok_or_else(|| Status::resource_exhausted("Flight ticket size overflow"))?;
    let (peak, settles) = service_step::envelope_grant(working_bytes, charge_bytes);
    let mut charge = memory.reserve(peak).map_err(status)?;
    let mut bytes = Vec::with_capacity(bound);
    protobuf::bytes::encode(1, &type_url, &mut bytes);
    if service_step::writes_bytes_field(value_len) {
        protobuf::encode_key(2, protobuf::WireType::LengthDelimited, &mut bytes);
        protobuf::encode_varint(value_len as u64, &mut bytes);
        write_value(&mut bytes)?;
    }
    if settles {
        Arc::get_mut(&mut charge).ok_or_else(|| Status::internal("Flight reply's memory grant is shared"))?
            .settle_to(charge_bytes).map_err(status)?;
    }
    Ok(wire::retain(bytes, charge))
}

#[cfg(test)]
mod tests {
    use super::{Any, Calls, Command, MemoryBudget, MetadataMap, ResponseCookieAction, ServerStatus, Status, TicketStatementQuery,
        command, header_value, query_ticket, short_replies, wire, write_session_headers};
    use arrow_flight::sql::{CommandGetCatalogs, CommandPreparedStatementQuery, CommandPreparedStatementUpdate, CommandStatementIngest,
        CommandStatementQuery, CommandStatementUpdate, ProstMessageExt};
    use bytes::Bytes;
    use futures::{FutureExt, StreamExt};
    use prost::Message;
    use std::{cell::Cell, sync::Arc};
    use tokio::sync::watch;

    #[test]
    fn session_headers_transfer_their_storage_and_preserve_unrelated_error_details() {
        let value = String::from("a routed delivery witness");
        let start = value.as_ptr();
        let encoded = header_value(value).unwrap();
        assert_eq!(encoded.as_bytes().as_ptr(), start);
        for (action, cookie, bearer) in [
            (ResponseCookieAction::None, None, None),
            (ResponseCookieAction::ClearCookie, Some("arrow_flight_session_id=id; Max-Age=0"), None),
            (ResponseCookieAction::SetCookieOnly, Some("arrow_flight_session_id=id"), None),
            (ResponseCookieAction::SetCookieAndBearer, Some("arrow_flight_session_id=id"), Some("Bearer id")),
        ] {
            let mut headers = MetadataMap::new();
            headers.insert("other", "kept".parse().unwrap());
            write_session_headers(&mut headers, action, "id").unwrap();
            assert_eq!(headers.get("other").unwrap(), "kept");
            assert_eq!(headers.get("set-cookie").map(|v| v.to_str().unwrap()), cookie);
            assert_eq!(headers.get("authorization").map(|v| v.to_str().unwrap()), bearer);
        }
        let mut headers = MetadataMap::new();
        assert!(write_session_headers(&mut headers, ResponseCookieAction::SetCookieAndBearer, "invalid\n").is_err());
        assert!(headers.is_empty());
    }

    #[tokio::test]
    async fn short_replies_hold_admission_and_pull_nothing_past_a_refusal() {
        let held = Arc::new(());
        let pulled = Cell::new(0);
        let values = [Ok(1), Err(Status::cancelled("stop")), Ok(3)].into_iter().inspect(|_| pulled.set(pulled.get() + 1));
        let mut replies = short_replies(Arc::clone(&held), values);
        assert_eq!(pulled.get(), 0);
        assert_eq!(replies.next().await.unwrap().unwrap(), 1);
        assert_eq!(pulled.get(), 1);
        assert_eq!(replies.next().await.unwrap().unwrap_err().code(), tonic::Code::Cancelled);
        assert_eq!(Arc::strong_count(&held), 2);
        assert!(replies.next().await.is_none());
        assert_eq!(Arc::strong_count(&held), 1);
        assert_eq!(pulled.get(), 2);

        let mut empty = short_replies(Arc::clone(&held), std::iter::empty::<Result<(), Status>>());
        assert!(empty.next().await.is_none());
        assert_eq!(Arc::strong_count(&held), 1);
        let pending = short_replies(Arc::clone(&held), std::iter::once(Ok(())));
        assert_eq!(Arc::strong_count(&held), 2);
        drop(pending);
        assert_eq!(Arc::strong_count(&held), 1);
    }

    #[test]
    fn command_handles_borrow_each_envelope_and_keep_its_charge() {
        let id = Bytes::from_static(b"0123456789abcdef");
        let memory = MemoryBudget::new(1 << 20);
        for any in [
            TicketStatementQuery { statement_handle: id.clone() }.as_any(),
            CommandStatementQuery { query: "select 1".into(), transaction_id: Some(id.clone()) }.as_any(),
            CommandPreparedStatementQuery { prepared_statement_handle: id.clone() }.as_any(),
            CommandStatementUpdate { query: "delete from docs".into(), transaction_id: Some(id.clone()) }.as_any(),
            CommandPreparedStatementUpdate { prepared_statement_handle: id.clone() }.as_any(),
            CommandStatementIngest { transaction_id: Some(id.clone()), ..Default::default() }.as_any(),
        ] {
            let size = any.encoded_len();
            let bytes = wire::retain(any.encode_to_vec(), memory.reserve(size).unwrap());
            let range = bytes.as_ptr_range();
            let decoded = command(bytes).unwrap();
            assert_eq!(decoded, Command::try_from(any).unwrap());
            let handle = match decoded {
                Command::TicketStatementQuery(query) => query.statement_handle,
                Command::CommandStatementQuery(query) => query.transaction_id.unwrap(),
                Command::CommandPreparedStatementQuery(query) => query.prepared_statement_handle,
                Command::CommandStatementUpdate(update) => update.transaction_id.unwrap(),
                Command::CommandPreparedStatementUpdate(update) => update.prepared_statement_handle,
                Command::CommandStatementIngest(ingest) => ingest.transaction_id.unwrap(),
                _ => panic!("missing handle"),
            };
            assert_eq!(handle, id);
            assert!(range.contains(&handle.as_ptr()));
            assert_eq!(memory.used_bytes(), size);
            drop(handle);
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn command_metadata_unknown_types_and_malformed_payloads_keep_arrows_semantics() {
        for envelope in [CommandGetCatalogs::default().as_any(), Any { type_url: "other".into(), value: Bytes::from_static(b"opaque") }] {
            assert_eq!(command(envelope.encode_to_vec().into()).unwrap(), Command::try_from(envelope).unwrap());
        }
        let bad = Any { type_url: TicketStatementQuery::type_url().into(), value: Bytes::from_static(&[10, 4, 1]) };
        let error = command(bad.encode_to_vec().into()).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(error.message(), Command::try_from(bad).unwrap_err().to_string().as_str());
    }

    /// A call that logged in while the service stopped was once counted after the service had reported that it stopped.
    #[test]
    fn a_closed_service_lets_no_call_in_and_waits_for_those_inside() {
        let (sender, status) = watch::channel(ServerStatus::default());
        let calls = Calls::new(sender);
        let first = calls.enter().expect("an open service");
        let second = calls.enter().expect("an open service");
        assert_eq!(status.borrow().active_calls, 2);
        calls.close();
        assert!(calls.enter().is_none());
        calls.leave(first);
        assert_eq!(status.borrow().active_calls, 1);
        let mut drained = Box::pin(calls.drained());
        assert!(drained.as_mut().now_or_never().is_none());
        calls.leave(second);
        assert!(drained.as_mut().now_or_never().is_some());
        assert!(calls.enter().is_none());
        assert_eq!(status.borrow().active_calls, 0);
    }

    #[test]
    fn an_open_service_without_calls_has_not_drained() {
        let (sender, _status) = watch::channel(ServerStatus::default());
        let calls = Calls::new(sender);
        assert!(calls.drained().now_or_never().is_none());
        calls.close();
        assert!(calls.drained().now_or_never().is_some());
    }

    #[test]
    fn envelope_omits_only_the_empty_value() {
        for value in [Bytes::new(), Bytes::from_static(b"x")] {
            let expected = Any { type_url: "test".into(), value: value.clone() }.encode_to_vec();
            let memory = MemoryBudget::new(expected.len() + 128);
            let encoded = super::write_envelope("test", value.len(), &memory, 0, |bytes| {
                assert!(!value.is_empty());
                bytes.extend_from_slice(&value);
                Ok(())
            }).unwrap();
            assert_eq!(encoded.as_ref(), expected);
            assert_eq!(memory.used_bytes(), expected.len() + 128);
        }
    }

    #[test]
    fn query_ticket_writes_the_protobuf_envelope_under_its_final_size_budget() {
        for len in [1, 2, 125, 126, 127, 128, 16_383, 16_384, 65_537] {
            let handle = Bytes::from((0..len).map(|index| ((index + 4) % 251) as u8).collect::<Vec<_>>());
            let expected = TicketStatementQuery { statement_handle: handle.clone() }.as_any().encode_to_vec();
            let memory = MemoryBudget::new(len + expected.len() + 128);
            let charged_input = wire::retain(handle.clone(), memory.reserve(len).unwrap());
            let (&tag, body) = charged_input.split_first().unwrap();
            let encoded = query_ticket(tag, body, &memory).unwrap();
            drop(charged_input);
            assert_eq!(encoded.as_ref(), expected);
            let envelope = Any::decode(encoded.clone()).unwrap();
            assert_eq!(envelope.unpack::<TicketStatementQuery>().unwrap().unwrap().statement_handle, handle);
            assert_eq!(memory.used_bytes(), expected.len() + 128);
            drop((encoded, envelope));
            assert_eq!(memory.used_bytes(), 0);
        }
    }
}
