use rtdb_session::node_runtime::registry::{Leased, Lookup, Registry, lease_duration};
use std::{pin::Pin, sync::{Arc, Mutex, MutexGuard, PoisonError}};
use arrow_flight::{self as flight, flight_service_server::FlightService, sql::{Any, Command, ProstMessageExt, TicketStatementQuery}};
use bytes::Bytes;
use futures::Stream;
use prost::{Message, encoding::{self as protobuf, WireType}};
use rtdb_auth::Authenticator;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_crypto::symmetric::same_secret;
use rtdb_session::{host::SessionHost, node_runtime::Node};
use rtdb_auth::{AnswerRelease, Right};
use logkeeper_effects::WallClock;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;
use rtdb_database::delivery::{DeliveryCutoff, DeliveryGrant};
use rtdb_database::serving::ServingAttachment;
use rtdb_grpc::status::{arrow, cancelled, flight_unsupported as unsupported};
use rtdb_wire::grpc::anomaly as status;
use rtdb_grpc::arrow as wire;
use rtdb_auth::chain::ChainAdmission;
use rtdb_grpc::admission::{ActorShare, ActorShares, actor_shares};
use rtdb_grpc::login;
use rtdb_session::admission::ServiceAdmission;
use rtdb_session::connection::{Caller, CallerOwner};
use crate::drain_gate::{DrainGate, GateEntry};
use crate::service_step::{self, ActionStreamStep, ResponseCookieAction, SessionErrorKind};
use crate::{AnalyticalEndpointRouter, FORWARDED_PEER_HEADER, FlightPeerVerifier, FlightPorts, FlightTransport, StaticAnalyticalRouter, auth::{self, Authentication}, sessions::{FlightClientSession, FlightSessionKeyring, SessionPlacement}, state::{ConnectionResource, Prepared, PreparedScope, Transaction}, ticket::FlightReadHints};

pub(crate) const CLOSE_SESSION: &str = "CloseSession";

pub(crate) type Output<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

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
    chains: Option<ChainAdmission>,
    pub cancellation: CancellationToken,
    pub sessions: Registry<String, FlightClientSession>,
    pub transactions: Registry<Bytes, Transaction>,
    pub prepared: Registry<Bytes, Prepared>,
    pub(crate) auth: Authentication,
    permits: Arc<Semaphore>,
    /// Where a caller that opens a session waits while it is not known, apart from `permits`.
    logins: login::LoginPlaces,
    shares: Arc<ActorShares>,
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

/// One leased handle's place among the service's leases and in its caller's share of them.
pub(crate) struct LeasePlace { _share: ActorShare, _permit: OwnedSemaphorePermit }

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
    /// The request's W3C `traceparent`, passed explicitly to the statements the call runs.
    pub trace_parent: Option<rtdb_observe::SpanContext>,
    admission: Arc<Admission>,
    _share: ActorShare,
    _lease: Option<AcquiredSession>,
    _active_call: Option<Arc<dyn Send + Sync>>,
    _reservation: Arc<MemoryReservation>,
    egress: Arc<rtdb_database::delivery::egress::StreamEgress>,
    routed_delivery: bool,
}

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
    pub(crate) fn monotonic(&self) -> Arc<dyn logkeeper_effects::Monotonic> { self.service.0.node.monotonic() }
    pub(crate) fn wall(&self) -> Arc<dyn WallClock> { Arc::clone(self.service.0.node.clock()) }
    pub(crate) fn hold_attachment(&mut self, database: &rtdb_session::node_runtime::Database) {
        if self._active_call.is_none() {
            self._active_call = self.service.0.node.hold_active_call(database).map(Arc::from);
        }
    }

    /// Hands one answer frame to the connection's answer egress under `grant`, consuming the `release` authority for
    /// it, and, on a routed call, under `relay`.
    pub(crate) fn handoff(&self, grant: DeliveryGrant, release: AnswerRelease, relay: Option<DeliveryCutoff>) -> Result<(), Status> {
        self.egress.admit(grant, release, relay).map_err(status)
    }

    /// The response headers of an answer whose first frame `grant` delivers, and the routed cutoff every frame of it is
    /// fenced by. A routed answer carries the keeper witness of a fresh round of the call's database, with the cutoff's
    /// window capped from its floor (Lean `Logkeeper.WitnessedTime.Relay`); a database not attached here has none, and
    /// its routed answer is refused.
    pub(crate) async fn delivery_headers(
        &self, grant: &DeliveryGrant, streaming: bool,
    ) -> Result<(tonic::metadata::MetadataMap, Option<DeliveryCutoff>), Status> {
        let mut headers = self.response(())?.metadata().clone();
        let cutoff = if self.routed_delivery {
            rtdb_database::delivery::egress::routed_answer_cutoff(grant.transport_deadline(), streaming, self.monotonic(), self.wall())
        } else { None };
        if let Some(cutoff) = &cutoff {
            let attachment = self.service.0.node.catalog().database(&self.database)
                .map_err(|_| Status::unavailable("The Flight answer has no keeper witness to route"))?;
            let witness = attachment.placed().relay_witness(cutoff).await.map_err(status)?;
            let wire = rtdb_database::delivery::relay_witness_header(&witness);
            headers.insert(rtdb_grpc::origin::DELEGATION_HEADER, wire.parse().map_err(arrow)?);
        }
        Ok((headers, cutoff))
    }

    pub fn response<T>(&self, value: T) -> Result<Response<T>, Status> {
        let mut response = Response::new(value);
        match service_step::response_cookie_action(self.session.closed(), self.minted, self.session.caller.mac.is_some()) {
            ResponseCookieAction::ClearCookie => {
                response.metadata_mut().insert("set-cookie", format!("{}={}; Max-Age=0", auth::COOKIE, self.session.id).parse().map_err(arrow)?);
            }
            ResponseCookieAction::SetCookieOnly => {
                response.metadata_mut().insert("set-cookie", format!("{}={}", auth::COOKIE, self.session.id).parse().map_err(arrow)?);
            }
            ResponseCookieAction::SetCookieAndBearer => {
                response.metadata_mut().insert("set-cookie", format!("{}={}", auth::COOKIE, self.session.id).parse().map_err(arrow)?);
                response.metadata_mut().insert("authorization", format!("Bearer {}", self.session.id).parse().map_err(arrow)?);
            }
            ResponseCookieAction::None => {}
        }
        Ok(response)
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
        if let Ok(response) = self.response(()) { for key in ["set-cookie", "authorization"] { if let Some(value) = response.metadata().get(key) { error.metadata_mut().insert(key, value.clone()); } } }
        error
    }
}
impl Service {
    /// The Flight SQL service over `sessions`, the node's session host: its node serves the sessions, and its pool's
    /// keyring seals the service's tickets.
    pub fn new(sessions: SessionHost, auth: Arc<Authenticator>, transport: FlightTransport, ports: FlightPorts, clock: Arc<dyn WallClock>, cancellation: CancellationToken, status: watch::Sender<ServerStatus>) -> rtdb_value::error::Result<Self> {
        let node = sessions.node().clone();
        let keyring = FlightSessionKeyring::new(Arc::clone(sessions.keyring()));
        let memory = Arc::clone(node.memory());
        let clock: Arc<dyn Fn() -> rtdb_value::timestamp::Timestamp + Send + Sync> = Arc::new(move || rtdb_value::timestamp::Timestamp(clock.now().as_micros()));
        let FlightPorts { forwarded_peer, chains, analytical_router } = ports;
        let analytical_router = analytical_router.unwrap_or_else(|| {
            Arc::new(StaticAnalyticalRouter::new(transport.analytical_endpoints.clone()))
        });
        let analytical_memory = transport.analytical_memory_bytes().map(MemoryBudget::new);
        let call_shares = actor_shares(transport.maximum_concurrent_calls, &auth, chains.is_some());
        let lease_shares = actor_shares(transport.maximum_leases, &auth, chains.is_some());
        Ok(Self(Arc::new(Inner {
            sessions: Registry::new(clock.clone(), memory.clone()), transactions: Registry::new(clock.clone(), memory.clone()), prepared: Registry::new(clock, memory), auth: Authentication::new(auth, keyring), permits: Arc::new(Semaphore::new(transport.maximum_concurrent_calls)), logins: login::LoginPlaces::new(transport.maximum_concurrent_calls), shares: call_shares, leases: Arc::new(Semaphore::new(transport.maximum_leases)), lease_shares, analytical_memory, analytical_router, node, transport, forwarded_peer, chains, cancellation, calls: Calls::new(status) })))
    }
    pub(crate) fn check_attachment(&self, call: &Call, database: &Arc<rtdb_session::node_runtime::Database>) -> Result<(), Status> {
        rtdb_session::check_attachment(&call.session.caller.principal, database, &self.0.node, &call.cancellation)
            .map_err(rtdb_wire::grpc::anomaly)
    }
    /// A place for one more session, transaction or prepared statement of `principal`, held until the handle is dropped.
    /// The memory budget alone would let one caller that never closes its handles take the node's whole memory.
    pub(crate) fn lease_place(&self, principal: &rtdb_auth::Principal) -> Result<LeasePlace, Status> {
        let share = self.0.lease_shares.take(principal.receipt_namespace().into_bytes())
            .ok_or_else(|| Status::resource_exhausted("The caller's share of the Flight sessions, transactions and prepared statements is in use"))?;
        let permit = Arc::clone(&self.0.leases).try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("The Flight session, transaction and prepared statement limit is reached"))?;
        Ok(LeasePlace { _share: share, _permit: permit })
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
            self.0.transport.parallel_slices,
            self.0.analytical_router.eligible_count(),
        )
    }
    pub(crate) fn assign_slice_uris(
        &self,
        database_id: rtdb_value::coord::DatabaseId,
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
            principal_namespace: call.session.caller.principal.receipt_namespace().into_bytes(),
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
        if self.0.cancellation.is_cancelled() { return Err(cancelled()); }
        crate::config::refuse_unknown_headers(request.metadata()).map_err(status)?;
        let egress = rtdb_grpc::router::require_egress(request.extensions())?.clone();
        let transport = request.extensions().get::<rtdb_grpc::origin::RequestOrigin>();
        if transport.is_some_and(|transport| transport.relayed) {
            return Err(Status::permission_denied("The peer relay serves only gRPC writer calls"));
        }
        let sessions = &self.0.sessions;
        let full = || Status::resource_exhausted("Flight concurrent-call limit reached");
        // Nobody is logged in for a call that could not run.
        if self.0.permits.available_permits() == 0 { return Err(full()); }
        let memory = self.memory();
        let header_bytes = request.metadata().iter().try_fold(4096usize, |bytes, entry| {
            let size = match entry { tonic::metadata::KeyAndValueRef::Ascii(key, value) => wire::add(key.as_str().len(), value.as_encoded_bytes().len())?, tonic::metadata::KeyAndValueRef::Binary(key, value) => wire::add(key.as_str().len(), value.as_encoded_bytes().len())? };
            wire::add(bytes, wire::mul(size, 16)?)
        })?;
        let unknown = memory.reserve(header_bytes).map_err(status)?;
        // A known caller's place, its share of the places and the memory of its call. A caller that nobody knows yet
        // has none of them.
        let call_bytes = wire::add(header_bytes, wire::mul(body_bytes, 32)?)?;
        let place = |principal: &rtdb_auth::Principal| {
            let share = self.0.shares.take(principal.receipt_namespace().into_bytes())
                .ok_or_else(|| Status::resource_exhausted("The caller's share of the concurrent Flight calls is in use"))?;
            let permit = Arc::clone(&self.0.permits).try_acquire_owned().map_err(|_| full())?;
            let admission = Arc::new(Admission::new(self.clone(), permit)?);
            Ok::<_, Status>((share, admission, memory.reserve(call_bytes).map_err(status)?))
        };
        let requested_database = request.metadata().get("x-rtdb-database").map(|value| value.to_str().map_err(arrow)).transpose()?;
        let forwarded_peer = request.metadata().get(FORWARDED_PEER_HEADER);
        let credentials = login::Credentials::parse(request.metadata().as_ref())?;
        let cookie = auth::cookie(request); let bearer = credentials.bearer();
        // A capability chain opens its own session on a direct connection, admitted against the key that connection
        // proved (Pass N §2 `Admission`, Pass M §2); the session's later calls present its bearer on the same key.
        let chain = login::capability_chain(request.metadata().as_ref())?;
        if service_step::admit_chain_conflicts(chain.is_some(), cookie.is_some(), bearer.is_some(), forwarded_peer.is_some()) {
            return Err(login::unauthenticated("A capability chain opens its own Flight SQL session"));
        }
        if let (Some(cookie), Some(bearer)) = (cookie, bearer) { if !same_secret(cookie.as_bytes(), bearer.as_bytes()) { return Err(login::unauthenticated("the session cookie and bearer token name different sessions")); } }
        let (session, minted, lease, place) = if let Some(id) = bearer.or(cookie) {
            if forwarded_peer.is_some() {
                return Err(login::unauthenticated("Forwarded peer proof is for a new session"));
            }
            let id = id.to_owned();
            let session = match sessions.lookup(&id, true) {
                Lookup::Found(session) => session,
                Lookup::Expired(after) => {
                    let message = format!("session expired after {} idle", lease_duration(after));
                    return Err(session_error(bearer.is_some(), message));
                }
                Lookup::Unknown => return Err(session_error(bearer.is_some(), "unknown session")),
            };
            let lease = AcquiredSession { service: self.clone(), session: Arc::clone(&session) };
            if service_step::existing_session_closed_refused(session.closed(), route.session_close) {
                return Err(session_error(bearer.is_some(), "session closed"));
            }
            if let Some(capability) = session.caller.principal.capability()
                && transport.and_then(|transport| transport.proof.key()) != Some(capability.subject_key())
            {
                return Err(Status::permission_denied("The capability does not match the connection key"));
            }
            // The rules can name addresses, so whoever takes the session up is judged from where it stands. The forwarder of a proved
            // address proves it once, so the address of a later call through it is not known.
            let peer = if session.is_forwarded() { None } else {
                transport.and_then(|transport| transport.remote).or_else(|| request.remote_addr()).map(|address| address.ip().to_string())
            };
            self.0.auth.authenticator.admits_from(&session.caller.principal, peer.as_deref()).map_err(login::auth_error)?;
            if let Some(raw) = credentials.raw() {
                if session.caller.mac.is_none_or(|mac| !same_secret(&mac, &self.0.auth.keyring.credential_mac(raw))) { return Err(login::unauthenticated("these credentials aren't the ones the session was authenticated with")); }
            }
            let place = place(&session.caller.principal)?;
            let verified = self.0.cancellation.run_until_cancelled(session.caller.principal.revalidate(self.0.node.now())).await.ok_or_else(cancelled)?;
            if let Err(error) = verified {
                if service_step::session_retire_on_revalidate_error(error.category().leaves_unjudged()) { self.retire_session(&session); }
                return Err(login::auth_error(error));
            }
            (session, false, Some(lease), place)
        } else {
            let catalog = self.0.node.catalog();
            let placed_name = || requested_database.filter(|name| !name.is_empty())
                .ok_or_else(|| Status::invalid_argument("A placed Flight SQL session requires x-rtdb-database"));
            let (peer, verified_attachment) = if let Some(proof) = forwarded_peer {
                let verifier = self.0.forwarded_peer.as_ref()
                    .ok_or_else(|| login::unauthenticated("This listener does not accept forwarded peers"))?;
                let proof = proof.to_str().map_err(|_| login::unauthenticated("Invalid forwarded peer proof"))?;
                let invalid_peer = || login::unauthenticated("Invalid forwarded peer proof");
                let attachment = catalog.database(placed_name()?).map_err(|_| invalid_peer())?;
                let peer = verifier.verify(proof, &attachment).map_err(|_| invalid_peer())?;
                (Some(peer.to_string()), Some(attachment))
            } else {
                (transport.and_then(|transport| transport.remote).or_else(|| request.remote_addr()).map(|address| address.ip().to_string()), None)
            };
            let logging_in = async {
                match chain {
                    Some(raw) => self.admit_chain(raw, &credentials, transport, peer.as_deref()).await,
                    None => self.0.auth.authenticate(transport.map(|origin| origin.listener).unwrap_or_default(), &credentials, peer.as_deref()).await,
                }
            };
            let remote = transport.and_then(|transport| transport.remote).or_else(|| request.remote_addr());
            let caller = self.0.cancellation.run_until_cancelled(self.0.logins.run(remote, logging_in))
                .await.ok_or_else(cancelled)??;
            let place = place(&caller.principal)?;
            let (catalog_missing, stateless_port) = if self.is_stateless_analytical() && verified_attachment.is_none() {
                (self.0.node.catalog().database(placed_name()?).is_err(), self.0.node.stateless_analytical())
            } else {
                (false, None)
            };
            let stateless_placement = if service_step::stateless_placement_eligible(
                self.is_stateless_analytical(),
                verified_attachment.is_some(),
                catalog_missing,
                stateless_port.is_some(),
            ) && let Some(port) = stateless_port
            {
                let name = placed_name()?;
                let grant = port
                    .admit_database(name, &caller.principal, &self.0.cancellation)
                    .await
                    .map_err(status)?;
                Some(SessionPlacement::stateless(name.into(), grant.database_id))
            } else {
                None
            };
            let placement = if let Some(stateless) = stateless_placement {
                stateless
            } else {
                let placement = {
                    let name = placed_name()?;
                    let attachment = ServiceAdmission::new(self.0.node.clone())
                        .resolve_and_check(&caller.principal, name, Right::Read, &self.0.cancellation)
                        .map_err(status)?;
                    if verified_attachment.is_some_and(|verified| !Arc::ptr_eq(&verified, &attachment)) {
                        return Err(login::unauthenticated("Invalid forwarded peer proof"));
                    }
                    SessionPlacement::catalog(attachment.name().into(), &attachment)
                };
                placement
            };
            let capacity = service_step::session_memory_capacity(placement.name().len())
                .ok_or_else(|| Status::resource_exhausted("Flight session memory capacity overflow"))?;
            let session_id = Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes()).to_string();
            let session = Arc::new(FlightClientSession::new(session_id, Arc::clone(&caller),
                placement, forwarded_peer.is_some(), self.lease_place(&caller.principal)?,
                memory.reserve(capacity).map_err(status)?));
            sessions.insert(session.id.clone(), Arc::clone(&session), self.0.transport.session_idle_timeout,
                self.0.transport.session_unclaimed_timeout, true, session.id.len()).map_err(status)?;
            let lease = AcquiredSession { service: self.clone(), session: Arc::clone(&session) };
            (session, true, Some(lease), place)
        };
        let (share, admission, reservation) = place;
        drop(unknown);
        // From here the caller's own memory pays for the message.
        if let Some(arrived) = request.extensions().get::<rtdb_grpc::request_body::DecodeMemory>() { arrived.release(); }
        let (database, attachment) = if route.session_close {
            session.resolve_close_route(requested_database, &self.0.node)?
        } else {
            session.resolve_database(requested_database, &self.0.node)?
        };
        if let Some(attachment) = &attachment {
            attachment.serving().placed().authorize_provisioned(session.caller.principal.tenant_member()).map_err(status)?;
        } else if !route.session_close && let Some(expected_id) = session.stateless_database_id() {
            let port = self.0.node.stateless_analytical().ok_or_else(crate::state::placement_changed)?;
            let grant = port
                .admit_database(&database, &session.caller.principal, &self.0.cancellation)
                .await
                .map_err(status)?;
            if grant.database_id != expected_id {
                return Err(crate::state::placement_changed());
            }
        }
        let active_call = attachment.as_deref().and_then(|attachment| self.0.node.hold_active_call(attachment)).map(Arc::from);
        let delivery_route = request.metadata().get(rtdb_grpc::origin::DELEGATION_HEADER);
        let isolated_watch = delivery_route.is_some_and(|header| header == rtdb_grpc::origin::ISOLATED_WATCH_FORWARD);
        let trace_parent = request.metadata().get("traceparent")
            .and_then(|value| value.to_str().ok()).and_then(rtdb_observe::parse_traceparent);
        let call = Call { service: self.clone(), session, minted, database, cancellation: self.0.cancellation.child_token(),
            trace_parent, admission, _share: share, _lease: lease, _active_call: active_call, _reservation: reservation,
            egress,
            routed_delivery: service_step::routed_delivery_enabled(isolated_watch, delivery_route.is_some_and(|header| header == "forward")),
        };
        self.publish(); Ok(call)
    }
    /// The caller a capability chain makes on `transport`: admitted against the key the connection proved, with an
    /// account only when the chain's login method proves one.
    async fn admit_chain(
        &self,
        raw: &[u8],
        credentials: &login::Credentials<'_>,
        transport: Option<&rtdb_grpc::origin::RequestOrigin>,
        peer: Option<&str>,
    ) -> Result<Arc<Caller<rtdb_auth::Principal>>, Status> {
        let chains = self.0.chains.as_ref()
            .ok_or_else(|| login::unauthenticated("capability chains require configured trust roots"))?;
        let origin = transport.ok_or_else(|| login::unauthenticated("A capability chain requires a direct connection"))?;
        let principal = login::admit_chain(
            &self.0.auth.authenticator, origin.listener, credentials, peer, "Flight SQL",
            chains, raw, origin.proof, self.0.node.clock().now(),
        ).await?;
        Ok(Arc::new(Caller {
            owner: CallerOwner::Authenticated(Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes())),
            principal,
            mac: credentials.raw().map(|raw| self.0.auth.keyring.credential_mac(raw)),
        }))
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
fn session_error(bearer: bool, message: impl Into<String>) -> Status {
    match service_step::session_error_kind(bearer) {
        SessionErrorKind::Unauthenticated => Status::unauthenticated(message),
        SessionErrorKind::NotFound => Status::not_found(message),
    }
}
pub(crate) fn command(bytes: &[u8]) -> Result<Command, Status> { Command::try_from(Any::decode(bytes).map_err(arrow)?).map_err(arrow) }
pub(crate) fn result_stream<T: Send + 'static>(call: Call, values: Vec<Result<T, Status>>) -> Result<Response<Output<T>>, Status> {
    let headers = call.response(())?.metadata().clone();
    let stream: Output<T> = Box::pin(async_stream::stream! { let _call = call; for value in values { yield value; } });
    let mut response = Response::new(stream); *response.metadata_mut() = headers; Ok(response)
}

/// Streams an action's replies, ending at the first refusal. An action reply carries no database answer, so it takes
/// no answer release and passes no answer egress.
pub(crate) fn action_result_stream(
    call: Call, values: Vec<Result<flight::Result, Status>>,
) -> Result<Response<Output<flight::Result>>, Status> {
    if !values.iter().any(Result::is_ok) { return result_stream(call, values); }
    let headers = call.response(())?.metadata().clone();
    let stream: Output<flight::Result> = Box::pin(futures::stream::unfold(
        (call, values.into_iter(), false),
        move |(call, mut values, stopped)| async move {
            let next = if stopped { None } else { values.next() };
            match service_step::action_stream_step(stopped, next.is_some(), next.as_ref().is_some_and(Result::is_err)) {
                ActionStreamStep::Stop => None,
                ActionStreamStep::YieldContinue => next.map(|value| (value, (call, values, false))),
                ActionStreamStep::YieldThenStop => next.map(|value| (value, (call, values, true))),
            }
        },
    ));
    let mut response = Response::new(stream);
    *response.metadata_mut() = headers;
    Ok(response)
}

#[tonic::async_trait]
impl FlightService for Service {
    type HandshakeStream = Output<flight::HandshakeResponse>;
    type ListFlightsStream = Output<flight::FlightInfo>;
    type DoGetStream = Output<flight::FlightData>;
    type DoPutStream = Output<flight::PutResult>;
    type DoActionStream = Output<flight::Result>;
    type ListActionsStream = Output<flight::ActionType>;
    type DoExchangeStream = Output<flight::FlightData>;
    async fn handshake(&self, request: Request<Streaming<flight::HandshakeRequest>>) -> Result<Response<Self::HandshakeStream>, Status> {
        let call = self.admit_call(&request, 0, RouteAdmission::ORDINARY).await?;
        result_stream(call, Vec::new())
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
            .map(|name| Ok(flight::ActionType { r#type: name.into(), description: name.into() })).collect())
    }
    async fn get_flight_info(&self, request: Request<flight::FlightDescriptor>) -> Result<Response<flight::FlightInfo>, Status> {
        let call = self.call(&request, request.get_ref().encoded_len()).await?;
        let hints = FlightReadHints::from_metadata(request.metadata()).map_err(|error| call.error(error))?;
        let descriptor = request.into_inner(); let cmd = command(&descriptor.cmd).map_err(|error| call.error(error))?;
        let work = async {
            let (schema, endpoints) = match cmd {
                Command::CommandStatementQuery(command) => if call.session.is_stateless_placement() {
                    if service_step::stateless_tx_refused(true, command.transaction_id.is_some()) { self.require_writable()?; }
                    rtdb_budget::future::boxed(|| self.stateless_query_endpoints(&call, &command.query, None, None, &hints)).await?
                } else {
                    let connection = self.tx_or_session(&call, command.transaction_id.as_ref()).await?;
                    rtdb_budget::future::boxed(|| self.query_endpoints(&call, connection, command.transaction_id.as_ref(), &command.query, None, None, &hints)).await?
                },
                Command::CommandPreparedStatementQuery(command) => {
                    let prepared = self.prepared(&call, &command.prepared_statement_handle)?;
                    let params = prepared.params().clone();
                    if call.session.is_stateless_placement() {
                        rtdb_budget::future::boxed(|| self.stateless_query_endpoints(&call, &prepared.sql, prepared.plan.as_ref(), params, &hints)).await?
                    } else {
                        let connection = self.scoped(&call, &prepared.scope).await?;
                        let tx = match &prepared.scope { PreparedScope::Transaction(h) => Some(h), PreparedScope::Session(_) => None };
                        rtdb_budget::future::boxed(|| self.query_endpoints(&call, connection, tx, &prepared.sql, prepared.plan.as_ref(), params, &hints)).await?
                    }
                }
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
        let command = command(&request.into_inner().cmd).map_err(|error| call.error(error))?;
        let work = async {
            let schema = match command {
                Command::CommandStatementQuery(command) => {
                    if call.session.is_stateless_placement() {
                        if service_step::stateless_tx_refused(true, command.transaction_id.is_some()) {
                            self.require_writable()?;
                        }
                        self.describe_stateless(&call, &command.query, &hints).await?.0
                    } else {
                        let connection = self.tx_or_session(&call, command.transaction_id.as_ref()).await?;
                        self.describe(connection, &command.query, &hints).await?.0
                    }
                }
                Command::CommandPreparedStatementQuery(command) => {
                    let prepared = self.prepared(&call, &command.prepared_statement_handle)?;
                    if call.session.is_stateless_placement() {
                        self.describe_prepared_stateless(&call, &prepared.sql, &hints).await?
                    } else {
                        let connection = self.scoped(&call, &prepared.scope).await?;
                        self.describe_prepared(connection, &prepared.sql, &hints).await?
                    }
                }
                command => self.metadata_schema(&command)?,
            };
            Ok::<_, Status>(flight::SchemaResult { schema: wire::schema_message(&schema, self.memory())? })
        };
        let result = call.cancellation.run_until_cancelled(work).await.ok_or_else(cancelled).and_then(|result| result).map_err(|error| call.error(error))?; call.response(result)
    }
    async fn do_get(&self, request: Request<flight::Ticket>) -> Result<Response<Self::DoGetStream>, Status> {
        let call = self.call(&request, request.get_ref().encoded_len()).await?;
        let command = command(&request.into_inner().ticket).map_err(|error| call.error(error))?;
        match command {
            Command::TicketStatementQuery(ticket) => rtdb_budget::future::boxed(|| self.query_stream(call, ticket.statement_handle)).await,
            command => self.metadata_stream(call, command).await,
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

pub(crate) fn query_ticket(ticket: Bytes, memory: &Arc<MemoryBudget>) -> Result<Bytes, Status> {
    let query = TicketStatementQuery { statement_handle: ticket };
    let type_url = Bytes::from_static(TicketStatementQuery::type_url().as_bytes());
    let value_len = query.encoded_len();
    let type_len = protobuf::bytes::encoded_len(1, &type_url);
    let value_bound = service_step::query_ticket_value_bound(
        value_len,
        protobuf::key_len(2),
        protobuf::length_delimiter_len(value_len),
    )
    .ok_or_else(|| Status::resource_exhausted("Flight ticket size overflow"))?;
    let (bound, charge_bytes) = service_step::query_ticket_charge_bytes(type_len, value_bound)
        .ok_or_else(|| Status::resource_exhausted("Flight ticket size overflow"))?;
    let charge = memory.reserve(charge_bytes).map_err(status)?;
    let mut bytes = Vec::with_capacity(bound);
    protobuf::bytes::encode(1, &type_url, &mut bytes);
    if value_len != 0 {
        protobuf::encode_key(2, WireType::LengthDelimited, &mut bytes);
        protobuf::encode_varint(value_len as u64, &mut bytes);
        query.encode(&mut bytes).map_err(|error| Status::internal(error.to_string()))?;
    }
    Ok(wire::retain(bytes, charge))
}

#[cfg(test)]
mod tests {
    use super::{Any, Calls, MemoryBudget, ServerStatus, TicketStatementQuery, query_ticket, wire};
    use arrow_flight::sql::ProstMessageExt;
    use bytes::Bytes;
    use futures::FutureExt;
    use prost::Message;
    use tokio::sync::watch;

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
    fn query_ticket_writes_the_protobuf_envelope_under_its_final_size_budget() {
        for len in [0, 1, 125, 126, 127, 128, 16_384, 65_537] {
            let handle = Bytes::from((0..len).map(|index| (index % 251) as u8).collect::<Vec<_>>());
            let expected = TicketStatementQuery { statement_handle: handle.clone() }.as_any().encode_to_vec();
            let memory = MemoryBudget::new(len + expected.len() + 128);
            let charged_input = wire::retain(handle.clone(), memory.reserve(len).unwrap());
            let encoded = query_ticket(charged_input, &memory).unwrap();
            assert_eq!(encoded.as_ref(), expected);
            let envelope = Any::decode(encoded.clone()).unwrap();
            assert_eq!(envelope.unpack::<TicketStatementQuery>().unwrap().unwrap().statement_handle, handle);
            assert_eq!(memory.used_bytes(), expected.len() + 128);
            drop((encoded, envelope));
            assert_eq!(memory.used_bytes(), 0);
        }
    }
}
