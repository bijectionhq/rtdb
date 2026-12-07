use rtdb_native_api::action as native_action;
use rtdb_session::{connection::{ClientSession, SessionPlacement}, node_runtime::registry::{Leased, Lookup, Registry, lease_duration}};
use std::{pin::Pin, sync::Arc};
use arrow_flight::{self as flight, flight_service_server::FlightService, sql::{Any, Command, ProstMessageExt, TicketStatementQuery}};
use bytes::Bytes;
use futures::Stream;
use prost::{Message, encoding::{self as protobuf, WireType}};
use rtdb_auth::Authenticator;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_session::node_runtime::Node;
use rtdb_auth::{Clock, DatabaseAccess, GrantKind, SessionIdentity, Verb};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;
use rtdb_cell::database_handle::delivery::{DeliveryCutoff, DeliveryGrant};
use rtdb_native_api::flight::error::{arrow, cancelled, status, unsupported};
use rtdb_native_api::flight::wire;
use crate::{FORWARDED_PEER_HEADER, FlightConfig, auth::{self, Authentication, Credentials}, server::{Binding, ServerStatus}, state::{ConnectionResource, FlightNode, Prepared, PreparedScope, Transaction}};

pub(crate) const CLOSE_SESSION: &str = "CloseSession";

fn routed_answer_deadline(grant: Option<DeliveryCutoff>, streaming: bool, clock: &'static dyn rtdb_budget::runtime::HostClock) -> Option<DeliveryCutoff> {
    if !streaming { return grant; }
    // Later batches may load encrypted objects whose delivery grants last only one answer window.
    let window = DeliveryCutoff::answer_window(clock);
    Some(grant.map_or(window, |grant| grant.earlier(window)))
}

pub(crate) type Output<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;
#[derive(Clone)]
pub(crate) struct Service(pub Arc<Inner>);
pub(crate) struct Inner {
    pub node: Node,
    pub(crate) v1: crate::v1::State,
    pub config: FlightConfig,
    binding: Binding,
    pub cancellation: CancellationToken,
    pub sessions: Registry<String, ClientSession<FlightNode, (), ()>>,
    pub transactions: Registry<Bytes, Transaction>,
    pub prepared: Registry<Bytes, Prepared>,
    pub exact_read_slots: Arc<Semaphore>,
    pub exact_reads: Registry<Uuid, crate::v1::exact_read::ExactRead>,
    auth: Authentication,
    permits: Arc<Semaphore>,
    #[cfg(feature = "multi")]
    watch_memory: Arc<MemoryBudget>,
    pub status: watch::Sender<ServerStatus>,
}

#[derive(Clone, Copy)]
enum CallKind { Ordinary, Handshake, Action, SessionClose, V1Query, V1Changes, V1Capabilities, V1ExactRead, V1Action, V1CustodyRelease, V1Appointment, ManagedCreate, ManagedWorkload, TxStatus,
    #[cfg(feature = "multi")]
    Adapter,
    #[cfg(feature = "multi")]
    AdapterWatch,
}

impl CallKind {
    #[cfg(feature = "multi")]
    fn is_adapter(self) -> bool { matches!(self, Self::Adapter | Self::AdapterWatch) }

    fn uses_unary_permit(self) -> bool {
        #[cfg(feature = "multi")]
        if matches!(self, Self::AdapterWatch) { return false; }
        true
    }

    fn serves_assigned_follower(self) -> bool {
        matches!(self, Self::Handshake | Self::SessionClose | Self::V1Query | Self::V1Capabilities | Self::V1ExactRead)
    }

    fn verb(self, _pool_adapter: bool) -> Verb {
        match self {
            Self::Ordinary | Self::Action => Verb::UnscopedRoute,
            Self::Handshake => Verb::Connect,
            Self::SessionClose => Verb::Close,
            Self::V1Query => Verb::Query,
            Self::V1Changes => Verb::Changes,
            Self::V1Capabilities => Verb::Capabilities,
            Self::V1ExactRead => Verb::ExactRead,
            Self::V1Action => Verb::ScopedAction,
            Self::V1CustodyRelease => Verb::OriginalCustody,
            Self::V1Appointment => Verb::Transact,
            Self::ManagedCreate => Verb::CreateDeployment,
            Self::ManagedWorkload => Verb::ManagedWorkload,
            Self::TxStatus => Verb::TxStatus,
            #[cfg(feature = "multi")]
            Self::Adapter | Self::AdapterWatch if _pool_adapter => Verb::PoolAdapter,
            #[cfg(feature = "multi")]
            Self::Adapter | Self::AdapterWatch => Verb::Adapter,
        }
    }

    fn v1_admission_status(self, status: Status) -> Status {
        rtdb_native_api::error::map_status(status)
    }

    fn action(name: &str) -> Self {
        if name == CLOSE_SESSION {
            Self::SessionClose
        } else {
            Self::Action
        }
    }
}
pub(crate) struct Call {
    service: Service,
    pub session: Arc<ClientSession<FlightNode, (), ()>>,
    pub minted: bool,
    pub database: String,
    pub cancellation: CancellationToken,
    admission: Arc<Admission>,
    _lease: Option<AcquiredSession>,
    _active_call: Option<Arc<dyn Send + Sync>>,
    #[cfg(feature = "multi")]
    pub(crate) adapter_attachment: Option<Arc<rtdb_session::node_runtime::Database>>,
    _reservation: Arc<MemoryReservation>,
    egress: Option<Arc<crate::server::FlightEgress>>,
    routed_delivery: bool,
}

struct Admission { service: Service, permit: Option<OwnedSemaphorePermit> }
impl Admission {
    fn new(service: Service, permit: Option<OwnedSemaphorePermit>) -> Self { service.0.status.send_modify(|status| status.active_calls += 1); Self { service, permit } }
}
impl Drop for Admission { fn drop(&mut self) { self.permit.take(); self.service.0.status.send_modify(|status| status.active_calls -= 1); self.service.publish(); } }
struct AcquiredSession { service: Service, session: Arc<ClientSession<FlightNode, (), ()>> }
impl Drop for AcquiredSession { fn drop(&mut self) { self.service.0.sessions.release(&self.session.id); self.service.publish(); } }
impl Drop for Call {
    fn drop(&mut self) { self.cancellation.cancel(); self._lease.take(); }
}
impl Call {
    pub(crate) fn runtime_clock(&self) -> &'static dyn rtdb_budget::runtime::HostClock { self.service.0.node.runtime_clock() }
    pub(crate) fn hold_attachment(&mut self, database: &rtdb_session::node_runtime::Database) {
        if self._active_call.is_none() {
            self._active_call = self.service.0.node.hold_active_call(database).map(Arc::from);
        }
    }

    pub(crate) fn handoff(&self, grant: DeliveryGrant, relay: Option<DeliveryCutoff>) -> Result<(), Status> {
        if let Some(egress) = &self.egress { return egress.admit(grant, relay).map_err(status); }
        grant.check().map_err(status)?;
        if grant.is_bounded() || relay.is_some() { return Err(Status::unavailable("Flight answer transport has no delivery fence")); }
        grant.observe_answer();
        Ok(())
    }

    pub(crate) fn delivery_headers(
        &self, grant: &DeliveryGrant, streaming: bool,
    ) -> Result<(tonic::metadata::MetadataMap, Option<DeliveryCutoff>), Status> {
        let mut headers = self.response(())?.metadata().clone();
        let cutoff = if self.routed_delivery {
            routed_answer_deadline(grant.transport_deadline(), streaming, self.runtime_clock())
        } else { None };
        if let Some(cutoff) = cutoff {
            let wire = cutoff.wire_nanos().ok_or_else(|| Status::unavailable("Flight answer deadline cannot be routed"))?;
            headers.insert(crate::GATEWAY_ANSWER_DEADLINE_HEADER, wire.to_string().parse().map_err(arrow)?);
        }
        Ok((headers, cutoff))
    }

    pub fn response<T>(&self, value: T) -> Result<Response<T>, Status> {
        let mut response = Response::new(value);
        if self.session.closed() {
            if !self.minted { response.metadata_mut().insert("set-cookie", format!("{}={}; Max-Age=0", auth::COOKIE, self.session.id).parse().map_err(arrow)?); }
        } else if self.minted {
            response.metadata_mut().insert("set-cookie", format!("{}={}", auth::COOKIE, self.session.id).parse().map_err(arrow)?);
            if self.session.caller.mac.is_some() { response.metadata_mut().insert("authorization", format!("Bearer {}", self.session.id).parse().map_err(arrow)?); }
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
#[cfg(feature = "multi")]
struct AdapterExchangeCall {
    service: Service,
    call: Call,
    origin: rtdb_native_api::flight::exchange::RequestOrigin,
}

#[cfg(feature = "multi")]
impl rtdb_native_api::flight::exchange::ExchangeCall<rtdb_session::node_runtime::Database, rtdb_auth::Principal, DeliveryGrant, DeliveryCutoff> for AdapterExchangeCall {
    fn verified_credential(&self) -> bool { self.call.session.caller.verified_credential }
    fn origin(&self) -> rtdb_native_api::flight::exchange::RequestOrigin { self.origin }
    fn principal(&self) -> &Arc<rtdb_auth::Principal> { &self.call.session.caller.principal }
    fn authenticate_subscription(&self, capability_chain: &[u8]) -> rtdb_value::error::Result<Arc<rtdb_auth::Principal>> {
        self.service.0.auth.subscription_principal(capability_chain, self.origin.certificate, self.service.0.node.now())
    }
    fn database_name(&self) -> &str { &self.call.database }
    fn cancellation(&self) -> &CancellationToken { &self.call.cancellation }
    fn runtime_clock(&self) -> &'static dyn rtdb_budget::runtime::HostClock { self.call.runtime_clock() }
    fn memory(&self) -> &Arc<MemoryBudget> { self.call.memory() }

    fn attachment(&mut self) -> Result<Arc<rtdb_session::node_runtime::Database>, Status> {
        let catalog = self.service.0.node.catalog();
        let database = match self.call.adapter_attachment.take() {
            Some(database) => database,
            // A name with no open database here was dropped or moved: the caller re-resolves it (SPEC §9.2).
            None => catalog.database(&self.call.database).map_err(|_| {
                self.call.error(status(rtdb_value::error::Anomaly::gone(format!(
                    "No open database is named {} here",
                    self.call.database
                ))))
            })?,
        };
        self.call.hold_attachment(&database);
        self.check_attachment(&database)?;
        Ok(database)
    }

    fn attachment_named(&mut self, name: &str) -> Result<Arc<rtdb_session::node_runtime::Database>, Status> {
        self.call.database = name.to_owned();
        self.call.adapter_attachment = None;
        self.attachment()
    }

    fn check_attachment(&self, database: &Arc<rtdb_session::node_runtime::Database>) -> Result<(), Status> {
        self.service.check_attachment(&self.call, database)
    }

    fn response_metadata(&self) -> Result<tonic::metadata::MetadataMap, Status> {
        Ok(self.call.response(())?.metadata().clone())
    }

    fn error(&self, error: Status) -> Status { self.call.error(error) }

    fn delivery_headers(
        &self, grant: &DeliveryGrant, streaming: bool,
    ) -> Result<(tonic::metadata::MetadataMap, Option<DeliveryCutoff>), Status> {
        self.call.delivery_headers(grant, streaming)
    }

    fn handoff(&self, grant: DeliveryGrant, cutoff: Option<DeliveryCutoff>) -> Result<(), Status> {
        self.call.handoff(grant, cutoff)
    }
}

impl Service {
    pub fn new(node: Node, auth: Arc<Authenticator>, config: FlightConfig, clock: Arc<dyn Clock>, cancellation: CancellationToken, status: watch::Sender<ServerStatus>, binding: Binding) -> rtdb_value::error::Result<Self> {
        let memory = Arc::clone(node.memory());
        let clock: Arc<dyn Fn() -> rtdb_value::timestamp::Timestamp + Send + Sync> = Arc::new(move || clock.now());
        let runtime_clock = node.runtime_clock();
        let exact_reads = Registry::new(clock.clone(), memory.clone(), runtime_clock);
        #[cfg(feature = "multi")]
        let watch_memory = memory.scope_with_limit(256 * 1024 * 1024);
        Ok(Self(Arc::new(Inner {
            #[cfg(feature = "multi")]
            watch_memory,
            sessions: Registry::new(clock.clone(), memory.clone(), runtime_clock), transactions: Registry::new(clock.clone(), memory.clone(), runtime_clock), prepared: Registry::new(clock, memory, runtime_clock), exact_read_slots: Arc::new(Semaphore::new(64)), exact_reads, v1: Default::default(), auth: Authentication::new(auth), permits: Arc::new(Semaphore::new(config.maximum_concurrent_calls)), node, config, binding, cancellation, status })))
    }
    pub(crate) fn standalone_custody_owner(&self) -> Option<&'static str> {
        matches!(&self.0.binding, Binding::Standalone).then_some("xtdb")
    }
    #[cfg(feature = "multi")]
    pub(crate) fn follower(&self) -> Option<&crate::follower::FollowerRoute> {
        match &self.0.binding { Binding::Follower(route) => Some(route), _ => None }
    }
    pub(crate) fn follower_only(&self) -> bool {
        match &self.0.binding {
            Binding::Ordinary | Binding::Standalone => false,
            #[cfg(feature = "multi")]
            Binding::Follower(_) => true,
        }
    }
    pub fn memory(&self) -> &Arc<MemoryBudget> { self.0.node.memory() }
    /// The largest request message the transport decodes.
    pub(crate) fn request_bytes(&self) -> usize {
        self.0.config.maximum_message_bytes
    }
        pub(crate) fn ticket_binding<'a>(&self, call: &'a Call) -> crate::ticket::Binding<'a> {
        crate::ticket::Binding { mac: self.0.auth.keys.ticket_mac(), session: &call.session.id, owner: call.session.caller.owner }
    }
    fn fence_session(&self, session: &ClientSession<FlightNode, (), ()>) {
        session.close();
        self.0.exact_reads.close_where(|read| read.session == session.id);
    }
    fn retire_session(&self, session: &ClientSession<FlightNode, (), ()>) {
        self.fence_session(session);
        self.0.sessions.retire(&session.id);
    }
    pub fn sweep(&self) {
        self.0.sessions.sweep(); self.0.transactions.sweep(); self.0.prepared.sweep();
        self.0.exact_reads.sweep();
        self.publish();
    }
    pub fn close(&self) {
        self.0.cancellation.cancel();
        self.0.exact_reads.close();
        self.0.prepared.close(); self.0.transactions.close(); self.0.sessions.close();
        self.publish();
    }
    pub fn publish(&self) {
        let counts = (self.0.sessions.len(), self.0.transactions.len(), self.0.prepared.len());
        self.0.status.send_if_modified(|status| {
            let changed = (status.sessions, status.transactions, status.prepared_statements) != counts;
            (status.sessions, status.transactions, status.prepared_statements) = counts;
            changed
        });
    }
    pub async fn call<T>(&self, request: &Request<T>, body_bytes: usize) -> Result<Call, Status> {
        self.call_with_kind(request, body_bytes, CallKind::Ordinary).await
    }
    async fn call_with_kind<T>(&self, request: &Request<T>, body_bytes: usize, kind: CallKind) -> Result<Call, Status> {
        if self.0.cancellation.is_cancelled() { return Err(cancelled()); }
        if self.follower_only() && (!kind.serves_assigned_follower()
            || request.metadata().contains_key(FORWARDED_PEER_HEADER)
            || request.metadata().contains_key(crate::GATEWAY_ANSWER_DEADLINE_HEADER))
        {
            return Err(follower_refusal());
        }
        let transport = request.extensions().get::<crate::server::FlightConnectInfo>();
        #[cfg(feature = "multi")]
        if transport.is_some_and(|transport| transport.relayed) && !kind.is_adapter() {
            return Err(Status::permission_denied("The peer relay serves adapter exchanges"));
        }
        let is_handshake = matches!(kind, CallKind::Handshake);
        let sessions = &self.0.sessions;
        let permit = kind.uses_unary_permit().then(|| {
            Arc::clone(&self.0.permits).try_acquire_owned().map_err(|_| Status::resource_exhausted("Flight concurrent-call limit reached"))
        }).transpose()?;
        let admission = Arc::new(Admission::new(self.clone(), permit));
        let memory = self.memory();
        #[cfg(feature = "multi")]
        let memory = if matches!(kind, CallKind::AdapterWatch) {
            if transport.is_none_or(|transport| transport.client_certificate.is_none() || transport.relayed)
                || request.metadata().contains_key(FORWARDED_PEER_HEADER)
                || request.metadata().contains_key(crate::GATEWAY_ANSWER_DEADLINE_HEADER)
            {
                return Err(Status::permission_denied("A watch session requires a direct TLS client certificate"));
            }
            &self.0.watch_memory
        } else { memory };
        let header_bytes = request.metadata().iter().try_fold(4096usize, |bytes, entry| {
            let size = match entry { tonic::metadata::KeyAndValueRef::Ascii(key, value) => wire::add(key.as_str().len(), value.as_encoded_bytes().len())?, tonic::metadata::KeyAndValueRef::Binary(key, value) => wire::add(key.as_str().len(), value.as_encoded_bytes().len())? };
            wire::add(bytes, wire::mul(size, 16)?)
        })?;
        let reservation = memory.reserve(wire::add(header_bytes, wire::mul(body_bytes, 32)?)?).map_err(|error| {
            if kind.uses_unary_permit() { status(error) } else { Status::resource_exhausted("Flight watch-session memory limit reached") }
        })?;
        let requested_database = request.metadata().get("x-xtdb-database").map(|value| value.to_str().map_err(arrow)).transpose()?;
        let follower_attachment: Option<Arc<rtdb_session::node_runtime::Database>> = None;
        #[cfg(feature = "multi")]
        let (requested_database, follower_attachment) = if let Some(follower) = self.follower() {
            (Some(follower.select(request.metadata()).map_err(rtdb_native_api::error::follower)?), Some(follower.current(&self.0.node).map_err(rtdb_native_api::error::follower)?))
        } else { (requested_database, follower_attachment) };
        #[cfg(feature = "multi")]
        let pool_adapter = kind.is_adapter()
            && self.0.config.adapter.as_ref().is_some_and(|adapter| adapter.authenticates_each_request());
        #[cfg(not(feature = "multi"))]
        let pool_adapter = false;
        let forwarded_peer = request.metadata().get(FORWARDED_PEER_HEADER);
        let verb = kind.verb(pool_adapter);
        let admit_principal = |principal: &rtdb_auth::Principal, fresh_replica| {
            if let Some(grant) = principal.workload_grant() {
                grant.check_client_certificate(transport.and_then(|transport| transport.client_certificate)).map_err(status)?;
                if self.follower_only() || fresh_replica || forwarded_peer.is_some() {
                    return Err(Status::permission_denied("The credential requires its exact workload route"));
                }
            }
            if principal.label_scope().is_some() && fresh_replica {
                return Err(Status::permission_denied("The credential requires the scoped RTDB v1 route"));
            }
            let database = requested_database.filter(|name| !name.is_empty());
            principal.permits(verb, database).map(drop).map_err(status)
        };
        let credentials = Credentials::parse(request)?;
        let cookie = auth::cookie(request); let bearer = credentials.bearer();
        let capability_chain = auth::capability_chain(request.metadata())?;
        if capability_chain.is_some() && (!pool_adapter || !matches!(credentials, Credentials::None)
            || cookie.is_some() || forwarded_peer.is_some())
        {
            return Err(auth::unauthenticated("A capability chain must be the pool adapter request's sole credential"));
        }
        if pool_adapter && (cookie.is_some() || (credentials.raw().is_none() && capability_chain.is_none()) || forwarded_peer.is_some()) {
            return Err(auth::unauthenticated("Pool adapter requests require their own credentials"));
        }
        if let (Some(cookie), Some(bearer)) = (cookie, bearer) { if !auth::equal(cookie.as_bytes(), bearer.as_bytes()) { return Err(auth::unauthenticated("the session cookie and bearer token name different sessions")); } }
        let (session, minted, lease) = if let Some(id) = bearer.or(cookie) {
            if forwarded_peer.is_some() {
                return Err(auth::unauthenticated("Forwarded peer proof is for a new session"));
            }
            let id = id.to_owned();
            let found = if matches!(kind, CallKind::SessionClose) {
                sessions.lookup_for_close(&id)
            } else {
                sessions.lookup(&id, true)
            };
            let session = match found {
                Lookup::Found(session) => session,
                Lookup::Expired(after) => {
                    let message = format!("session expired after {} idle", lease_duration(after));
                    return Err(session_error(bearer.is_some(), message));
                }
                Lookup::Unknown => return Err(session_error(bearer.is_some(), "unknown session")),
            };
            let lease = AcquiredSession { service: self.clone(), session: Arc::clone(&session) };
            if session.closed() && !matches!(kind, CallKind::SessionClose) {
                return Err(session_error(bearer.is_some(), "session closed"));
            }
            if session.fresh_replica && !matches!(kind, CallKind::Action | CallKind::SessionClose | CallKind::V1Capabilities | CallKind::V1Action | CallKind::V1Appointment | CallKind::TxStatus) {
                return Err(Status::permission_denied("The fresh Flight session only admits its read route"));
            }
            if session.exact_read_only() && !matches!(kind, CallKind::SessionClose | CallKind::V1Capabilities | CallKind::V1Query) {
                return Err(Status::permission_denied("The exact-read Flight session only admits exact v1 queries"));
            }
            if let Some(raw) = credentials.raw() {
                if session.caller.mac.is_none_or(|mac| !auth::equal(&mac, &self.0.auth.keys.credential_mac(raw))) { return Err(auth::unauthenticated("these credentials aren't the ones the session was authenticated with")); }
            }
            let verified = self.0.cancellation.run_until_cancelled(session.caller.principal.revalidate(self.0.node.now())).await.ok_or_else(cancelled)?;
            if let Err(error) = verified {
                self.retire_session(&session);
                return Err(auth::auth_error(error));
            }
            admit_principal(&session.caller.principal, session.fresh_replica)?;
            (session, false, Some(lease))
        } else {
            let catalog = self.0.node.catalog();
            let placed_name = || requested_database.filter(|name| !name.is_empty())
                .ok_or_else(|| Status::invalid_argument("A placed Flight SQL session requires x-xtdb-database"));
            let (peer, verified_attachment, fresh_replica, exact_writer, exact_replica, resumed_principal) = if let Some(proof) = forwarded_peer {
                let verifier = self.0.config.forwarded_peer.as_ref()
                    .ok_or_else(|| auth::unauthenticated("This listener does not accept forwarded peers"))?;
                let proof = proof.to_str().map_err(|_| auth::unauthenticated("Invalid forwarded peer proof"))?;
                if let Some((peer, installation, instance, principal)) = verifier.verify_exact_replica_resume(proof).map_err(auth::auth_error)? {
                    if !matches!(kind, CallKind::V1Query | CallKind::V1Capabilities) {
                        return Err(Status::permission_denied("An exact-read failover proof admits only exact v1 queries and capabilities"));
                    }
                    let name = placed_name()?;
                    let resolver = self.0.config.exact_replicas.as_ref().ok_or_else(crate::state::placement_changed)?;
                    if resolver.resolve(name, installation, instance).is_none() {
                        return Err(crate::state::placement_changed());
                    }
                    (Some(peer.to_string()), None, false, false, Some((name.to_owned(), installation, instance)), Some(principal))
                } else if let Some((peer, installation, instance)) = verifier.verify_exact_replica(proof).map_err(auth::auth_error)? {
                    if !is_handshake {
                        return Err(Status::permission_denied("An exact-read route requires its Flight handshake"));
                    }
                    let name = placed_name()?;
                    let resolver = self.0.config.exact_replicas.as_ref().ok_or_else(crate::state::placement_changed)?;
                    if resolver.resolve(name, installation, instance).is_none() {
                        return Err(crate::state::placement_changed());
                    }
                    (Some(peer.to_string()), None, false, false, Some((name.to_owned(), installation, instance)), None)
                } else {
                    let attachment = catalog.database(placed_name()?).map_err(|_| crate::state::placement_changed())?;
                    if let Some((peer, principal)) = verifier.verify_exact_writer_resume(proof, &attachment).map_err(auth::auth_error)? {
                        if !matches!(kind, CallKind::V1Query | CallKind::V1Capabilities) {
                            return Err(Status::permission_denied("An exact-read failover proof admits only exact v1 queries and capabilities"));
                        }
                        (Some(peer.to_string()), Some(attachment), false, true, None, Some(principal))
                    } else if let Some(peer) = verifier.verify_exact_writer(proof, &attachment).map_err(auth::auth_error)? {
                        if !is_handshake {
                            return Err(Status::permission_denied("An exact-read route requires its Flight handshake"));
                        }
                        (Some(peer.to_string()), Some(attachment), false, true, None, None)
                    } else {
                        let (peer, fresh_replica) = verifier.verify(proof, &attachment).map_err(auth::auth_error)?;
                        if fresh_replica && !is_handshake {
                            return Err(Status::permission_denied("A replica route requires its fresh Flight handshake"));
                        }
                        (Some(peer.to_string()), Some(attachment), fresh_replica, false, None, None)
                    }
                }
            } else {
                (transport.and_then(|transport| transport.peer.remote_addr()).or_else(|| request.remote_addr()).map(|address| address.ip().to_string()), None, false, false, None, None)
            };
            let caller = match (&resumed_principal, capability_chain) {
                (Some(principal), _) => self.0.auth.authenticate_resumed(principal.as_deref(), peer.as_deref())?,
                (None, Some(chain)) => self.0.auth.authenticate_capability_chain(
                    chain, transport.and_then(|transport| transport.client_certificate), self.0.node.now(),
                )?,
                (None, None) => self.0.cancellation.run_until_cancelled(self.0.auth.authenticate(&credentials, peer.as_deref())).await.ok_or_else(cancelled)??,
            };
            if (exact_replica.is_some() || exact_writer)
                && (caller.principal.label_scope().is_some() || caller.principal.workload_grant().is_some())
            {
                return Err(Status::permission_denied("The exact-read route requires an unscoped principal"));
            }
            let exact_resume_principal = if exact_replica.is_some() || exact_writer {
                match &resumed_principal {
                    Some(principal) => Some(principal.clone().unwrap_or_default()),
                    None if matches!(credentials, Credentials::None | Credentials::Basic { .. }) => {
                        Some(caller.principal.user().unwrap_or_default().to_owned())
                    }
                    None => None,
                }
            } else {
                None
            };
            if self.follower_only() && (!caller.verified_credential || caller.principal.label_scope().is_some()) {
                return Err(auth::unauthenticated("The assigned follower requires verified unscoped credentials"));
            }
            admit_principal(&caller.principal, fresh_replica)?;
            if caller.principal.label_scope().is_some() && requested_database.is_none_or(str::is_empty) {
                return Err(Status::invalid_argument("A scoped credential requires x-xtdb-database"));
            }
            let placement = if let Some((name, installation, instance)) = exact_replica {
                caller.principal.authorize_database(&name, DatabaseAccess::Read).map_err(status)?;
                Some(SessionPlacement::ExactReplica { name, installation, instance })
            } else if let Some(attachment) = follower_attachment {
                caller.principal.authorize_database(attachment.name(), DatabaseAccess::Read).map_err(status)?;
                Some(SessionPlacement::catalog(attachment.name().into(), &attachment, false))
            } else if pool_adapter || caller.principal.workload_grant().is_some_and(|grant| matches!(grant.kind(), GrantKind::Serving | GrantKind::Provisioning | GrantKind::Feed | GrantKind::Direct | GrantKind::Footprint)) {
                None
            } else if let Some(grant) = caller.principal.workload_grant()
                .filter(|grant| matches!(grant.kind(), GrantKind::PlacementFence(_)))
            {
                let database = catalog.database(grant.database()).map_err(status)?;
                Some(SessionPlacement::catalog(database.name().into(), &database, false))
            } else {
                let name = placed_name()?;
                if caller.principal.label_scope().is_none() {
                    caller.principal.authorize_database(name, DatabaseAccess::Read).map_err(status)?;
                }
                let attachment = match verified_attachment { Some(attachment) => attachment, None => catalog.database(name).map_err(status)? };
                Some(SessionPlacement::catalog(attachment.name().into(), &attachment, exact_writer))
            };
            let capacity = 1024 + placement.as_ref().map_or(0, |placement| placement.name().len());
            let session = Arc::new(ClientSession::<FlightNode, (), ()>::new(Uuid::new_v4().to_string(), Arc::clone(&caller),
                placement, fresh_replica, None, None, false,
                exact_resume_principal,
                memory.reserve(capacity).map_err(|error| {
                    if kind.uses_unary_permit() { status(error) } else { Status::resource_exhausted("Flight watch-session memory limit reached") }
                })?));
            if pool_adapter {
                (session, false, None)
            } else {
            sessions.insert(session.id.clone(), Arc::clone(&session), self.0.config.session_idle_timeout,
                self.0.config.session_unclaimed_timeout, true, session.id.len()).map_err(status)?;
            let lease = AcquiredSession { service: self.clone(), session: Arc::clone(&session) };
            (session, true, Some(lease))
            }
        };
        let requested_database = requested_database
            .or_else(|| session.caller.principal.workload_grant().filter(|grant| !matches!(grant.kind(), GrantKind::Feed | GrantKind::Direct | GrantKind::Footprint)).map(|grant| grant.database()));
        let (database, attachment) = if session.caller.principal.workload_grant().is_some_and(|grant| matches!(grant.kind(), GrantKind::Direct | GrantKind::Footprint)) {
            (requested_database.unwrap_or_default().into(), None)
        } else if session.caller.principal.workload_grant().is_some_and(|grant| grant.kind() == GrantKind::Feed) {
            (String::new(), None)
        } else if matches!(kind, CallKind::SessionClose) {
            session.resolve_close_route(requested_database, &self.0.node)?
        } else {
            session.resolve_database(requested_database, &self.0.node)?
        };
        if let Some(scope) = session.caller.principal.label_scope() {
            scope.admit_database_name(&database).map_err(status)?;
        }
        if !matches!(kind, CallKind::SessionClose)
            && let Some((name, installation, instance)) = session.exact_replica()
            && self.0.config.exact_replicas.as_ref().and_then(|resolver| resolver.resolve(name, installation, instance)).is_none()
        {
            return Err(crate::state::placement_changed());
        }
        if let Some(attachment) = &attachment {
            attachment.serving().authorize_provisioned(session.caller.principal.user_id()).map_err(status)?;
        }
        let active_call = attachment.as_deref().and_then(|attachment| self.0.node.hold_active_call(attachment)).map(Arc::from);
        let delivery_route = request.metadata().get(crate::GATEWAY_ANSWER_DEADLINE_HEADER);
        let isolated_watch = delivery_route.is_some_and(|header| header == crate::ISOLATED_WATCH_FORWARD);
        let call = Call { service: self.clone(), session, minted, database, cancellation: self.0.cancellation.child_token(),
            admission, _lease: lease, _active_call: active_call, _reservation: reservation,
            #[cfg(feature = "multi")]
            adapter_attachment: if kind.is_adapter() { attachment } else { None },
            egress: transport.map(|transport| transport.egress.clone()),
            routed_delivery: isolated_watch || delivery_route.is_some_and(|header| header == "forward"),
        };
        self.publish(); Ok(call)
    }
    pub(crate) fn action_body_response(
        &self, call: Call, outcome: Result<Vec<u8>, Status>,
    ) -> Result<Response<Output<flight::Result>>, Status> {
        let result = outcome.map_err(|status| call.error(status))?;
        let charge = call
            .reserve(result.len())
            .map_err(|status| call.error(rtdb_native_api::error::map_status(status)))?;
        let body = rtdb_native_api::flight::wire::retain(result, charge);
        result_stream(call, vec![Ok(flight::Result { body })]).map_err(rtdb_native_api::error::map_status)
    }

    pub async fn admit_database(&self, database: &str) -> Result<bool, Status> {
        Ok(self.0.node.catalog().database(database).is_ok())
    }
    pub(crate) fn exact_replica(&self, call: &Call) -> Result<crate::ExactReplicaAttachment, Status> {
        let (name, installation, instance) = call.session.exact_replica()
            .ok_or_else(|| rtdb_native_api::error::unsupported("rtdb.v1.route"))?;
        self.0.config.exact_replicas.as_ref()
            .and_then(|resolver| resolver.resolve(name, installation, instance))
            .ok_or_else(|| rtdb_native_api::error::map_status(crate::state::placement_changed()))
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
fn session_error(bearer: bool, message: impl Into<String>) -> Status { if bearer { Status::unauthenticated(message) } else { Status::not_found(message) } }
pub(crate) fn command(bytes: &[u8]) -> Result<Command, Status> { Command::try_from(Any::decode(bytes).map_err(arrow)?).map_err(arrow) }
pub(crate) fn result_stream<T: Send + 'static>(call: Call, values: Vec<Result<T, Status>>) -> Result<Response<Output<T>>, Status> {
    let headers = call.response(())?.metadata().clone();
    let stream: Output<T> = Box::pin(async_stream::stream! { let _call = call; for value in values { if _call.cancellation.is_cancelled() { yield Err(cancelled()); break; } yield value; } });
    let mut response = Response::new(stream); *response.metadata_mut() = headers; Ok(response)
}

pub(crate) async fn action_result_stream(
    call: Call, values: Vec<Result<flight::Result, Status>>,
    plaintext: rtdb_cell::database_handle::delivery::AnswerRead,
) -> Result<Response<Output<flight::Result>>, Status> {
    if !values.iter().any(Result::is_ok) { return result_stream(call, values); }
    let first = call.cancellation.run_until_cancelled(plaintext.grant()).await.ok_or_else(cancelled)?.map_err(status)?;
    let (headers, cutoff) = call.delivery_headers(&first, false)?;
    let stream: Output<flight::Result> = Box::pin(futures::stream::unfold(
        (call, values.into_iter(), plaintext, Some(first), false),
        move |(call, mut values, plaintext, mut first, stopped)| async move {
            if stopped { return None; }
            let value = values.next()?;
            let result = call.cancellation.run_until_cancelled(async {
                let value = value?;
                let grant = match first.take() { Some(grant) => grant, None => plaintext.grant().await.map_err(status)? };
                call.handoff(grant, cutoff)?;
                Ok(value)
            }).await.unwrap_or_else(|| Err(cancelled()));
            let stop = result.is_err();
            Some((result, (call, values, plaintext, first, stop)))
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
        #[cfg(feature = "multi")]
        let admission_error = |status: Status| match self.0.config.adapter.as_ref().filter(|adapter| adapter.enabled()) {
            Some(adapter) => adapter.admission_status(status),
            None => status,
        };
        #[cfg(not(feature = "multi"))]
        let admission_error = |status: Status| status;
        let call = self.call_with_kind(&request, 0, CallKind::Handshake).await.map_err(admission_error)?;
        let exact_resume_principal = if call.minted && call.session.exact_read_only() {
            call.session.exact_resume_principal.clone()
        } else { None };
        let mut reply = result_stream(call, Vec::new()).map_err(admission_error)?;
        if let Some(principal) = exact_resume_principal {
            let mut value: tonic::metadata::MetadataValue<_> = principal.parse().map_err(arrow)?;
            value.set_sensitive(true);
            reply.metadata_mut().insert(crate::EXACT_FAILOVER_PRINCIPAL_HEADER, value);
        }
        Ok(reply)
    }
    async fn list_flights(&self, request: Request<flight::Criteria>) -> Result<Response<Self::ListFlightsStream>, Status> { let call = self.call(&request, request.get_ref().encoded_len()).await?; Err(call.error(unsupported())) }
    async fn poll_flight_info(&self, request: Request<flight::FlightDescriptor>) -> Result<Response<flight::PollInfo>, Status> { let call = self.call(&request, request.get_ref().encoded_len()).await?; Err(call.error(unsupported())) }
    async fn do_exchange(&self, request: Request<Streaming<flight::FlightData>>) -> Result<Response<Self::DoExchangeStream>, Status> {
        #[cfg(feature = "multi")]
        if let Some(adapter) = &self.0.config.adapter
            && adapter.enabled()
            && matches!(&self.0.binding, Binding::Ordinary)
        {
            let kind = {
                use rtdb_native_api::flight::exchange::WATCH_SESSION_HEADER;
                let mut values = request.metadata().get_all(WATCH_SESSION_HEADER).iter();
                match values.next() {
                    None => CallKind::Adapter,
                    Some(value) if value == "1" && values.next().is_none() && adapter.authenticates_each_request() => CallKind::AdapterWatch,
                    Some(_) => return Err(adapter.admission_status(Status::invalid_argument("Invalid watch-session header"))),
                }
            };
            let call = rtdb_budget::future::boxed(|| self.call_with_kind(&request, 0, kind))
                .await
                .map_err(|status| adapter.admission_status(status))?;
            let origin = request.extensions().get::<crate::server::FlightConnectInfo>().map(|transport| {
                rtdb_native_api::flight::exchange::RequestOrigin {
                    certificate: transport.client_certificate, remote: transport.peer.remote_addr(), relayed: transport.relayed,
                }
            }).unwrap_or_default();
            let context = AdapterExchangeCall { service: self.clone(), call, origin };
            return rtdb_budget::future::boxed(|| adapter.exchange(Box::new(context), request)).await;
        }
        let call = self.call(&request, 0).await?;
        Err(call.error(unsupported()))
    }
    async fn list_actions(&self, request: Request<flight::Empty>) -> Result<Response<Self::ListActionsStream>, Status> {
        let call = self.call(&request, 0).await?;
        let actions = ["BeginSavepoint", "BeginTransaction", "CreatePreparedStatement", "ClosePreparedStatement", "CreatePreparedSubstraitPlan", "CancelQuery", "EndSavepoint", "EndTransaction"];
        #[cfg(feature = "multi")]
        let actions = actions.into_iter().chain(rtdb_native_api::deployment::ACTIONS.into_iter().filter(|_| self.has_admin_route(&call)))
            .collect::<Vec<_>>();
        result_stream(call, actions.into_iter().chain(native_action::ACTIONS.into_iter()
            .filter(|name| !matches!(*name, native_action::MANAGED_WORKLOAD | native_action::OPEN_EXACT_READ | native_action::CLOSE_EXACT_READ)))
            .map(|name| Ok(flight::ActionType { r#type: name.into(), description: name.into() })).collect())
    }
    async fn get_flight_info(&self, request: Request<flight::FlightDescriptor>) -> Result<Response<flight::FlightInfo>, Status> {
        let call = self.call(&request, request.get_ref().encoded_len()).await?;
        let descriptor = request.into_inner(); let cmd = command(&descriptor.cmd).map_err(|error| call.error(error))?;
        let work = async {
            let (schema, ticket) = match cmd {
                Command::CommandStatementQuery(command) => { let connection = self.tx_or_session(&call, command.transaction_id.as_ref()).await?; rtdb_budget::future::boxed(|| self.query_info(&call, connection, command.transaction_id.as_ref(), &command.query, None, None)).await? }
                Command::CommandPreparedStatementQuery(command) => { let prepared = self.prepared(&call, &command.prepared_statement_handle)?; let params = prepared.params.lock().expect("parameters lock").clone(); let connection = self.scoped(&call, &prepared.scope).await?; let transaction = match &prepared.scope { PreparedScope::Transaction(handle) => Some(handle), PreparedScope::Session(_) => None }; rtdb_budget::future::boxed(|| self.query_info(&call, connection, transaction, &prepared.sql, prepared.plan.as_ref(), params)).await? }
                command => (self.metadata_schema(&command)?, command.into_any().encode_to_vec().into()),
            };
            Ok::<_, Status>(flight::FlightInfo { schema: wire::schema_message(&schema, self.memory())?, flight_descriptor: Some(descriptor), endpoint: vec![flight::FlightEndpoint { ticket: Some(flight::Ticket { ticket }), ..Default::default() }], total_records: -1, total_bytes: -1, ordered: false, app_metadata: Bytes::new() })
        };
        let mut result = call.cancellation.run_until_cancelled(work).await.ok_or_else(cancelled).and_then(|result| result).map_err(|error| call.error(error))?;
        result.schema = wire::retain(result.schema, Arc::clone(&call._reservation));
        call.response(result)
    }
    async fn get_schema(&self, request: Request<flight::FlightDescriptor>) -> Result<Response<flight::SchemaResult>, Status> {
        let call = self.call(&request, request.get_ref().encoded_len()).await?;
        let command = command(&request.into_inner().cmd).map_err(|error| call.error(error))?;
        let work = async {
            let schema = match command {
                Command::CommandStatementQuery(command) => { let connection = self.connection(&call, &call.database).await?; self.describe(connection, &command.query).await?.0 }
                Command::CommandPreparedStatementQuery(command) => { let prepared = self.prepared(&call, &command.prepared_statement_handle)?; let connection = self.scoped(&call, &prepared.scope).await?; self.describe_prepared(connection, &prepared.sql).await? }
                command => self.metadata_schema(&command)?,
            };
            Ok::<_, Status>(flight::SchemaResult { schema: wire::schema_message(&schema, self.memory())? })
        };
        let result = call.cancellation.run_until_cancelled(work).await.ok_or_else(cancelled).and_then(|result| result).map_err(|error| call.error(error))?; call.response(result)
    }
    async fn do_get(&self, request: Request<flight::Ticket>) -> Result<Response<Self::DoGetStream>, Status> {
        let ticket = &request.get_ref().ticket;
        if let Some(command) = native_action::decode_ticket(ticket) {
            let kind = match &command {
                native_action::Ticket::Query(_) => CallKind::V1Query,
                native_action::Ticket::Changes(_) => CallKind::V1Changes,
            };
            let call = self.call_with_kind(&request, request.get_ref().encoded_len(), kind)
                .await.map_err(rtdb_native_api::error::map_read_status)?;
            return self.v1_get(call, command).await;
        }
        let call = self.call(&request, request.get_ref().encoded_len()).await?;
        let command = command(&request.into_inner().ticket).map_err(|error| call.error(error))?;
        match command {
            Command::TicketStatementQuery(ticket) => rtdb_budget::future::boxed(|| self.query_stream(call, ticket.statement_handle)).await,
            command => self.metadata_stream(call, command).await,
        }
    }
    async fn do_put(&self, request: Request<Streaming<flight::FlightData>>) -> Result<Response<Self::DoPutStream>, Status> {
        let call = self.call(&request, 0).await?;
        rtdb_budget::future::boxed(|| self.upload(call, request.into_inner())).await
    }
    async fn do_action(&self, request: Request<flight::Action>) -> Result<Response<Self::DoActionStream>, Status> {
        let name = request.get_ref().r#type.as_str();
        if native_action::requests_funded_offer(name) {
            return Err(rtdb_native_api::error::funding_kernel_unavailable());
        }
        if native_action::is_action(name) {
            let kind = match name {
                native_action::CAPABILITIES => CallKind::V1Capabilities,
                native_action::OPEN_EXACT_READ | native_action::CLOSE_EXACT_READ => CallKind::V1ExactRead,
                native_action::MANAGED_CREATE => CallKind::ManagedCreate,
                native_action::MANAGED_WORKLOAD => CallKind::ManagedWorkload,
                native_action::TX_STATUS => CallKind::TxStatus,
                native_action::CUSTODY_RELEASE => CallKind::V1CustodyRelease,
                native_action::TRANSACT => CallKind::V1Appointment,
                _ => CallKind::V1Action,
            };
            let call = self.call_with_kind(&request, request.get_ref().encoded_len(), kind)
                .await.map_err(|status| kind.v1_admission_status(status))?;
            let action = request.into_inner();
            return rtdb_budget::future::boxed(|| self.v1_action(call, action)).await;
        }
        let kind = CallKind::action(name);
        let call = rtdb_budget::future::boxed(|| self.call_with_kind(&request, request.get_ref().encoded_len(), kind)).await?;
        rtdb_budget::future::boxed(|| self.action(call, request.into_inner())).await
    }
}

fn follower_refusal() -> Status {
    Status::permission_denied("The assigned follower does not serve this call")
}

pub(crate) fn query_ticket(ticket: Bytes, memory: &Arc<MemoryBudget>) -> Result<Bytes, Status> {
    let query = TicketStatementQuery { statement_handle: ticket };
    let type_url = Bytes::from_static(TicketStatementQuery::type_url().as_bytes());
    let value_len = query.encoded_len();
    let type_len = protobuf::bytes::encoded_len(1, &type_url);
    let value_bound = if value_len == 0 { 0 } else {
        wire::add(protobuf::key_len(2) + protobuf::length_delimiter_len(value_len), value_len)?
    };
    let bound = wire::add(type_len, value_bound)?;
    let charge = memory.reserve(wire::add(bound, 128)?).map_err(status)?;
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
    use super::{Any, CallKind, DeliveryCutoff, MemoryBudget, TicketStatementQuery, Verb, query_ticket, routed_answer_deadline, wire};
    use arrow_flight::sql::ProstMessageExt;
    use bytes::Bytes;
    use prost::Message;
    use std::sync::Arc;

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

    #[test]
    fn follower_admission_has_a_positive_query_allowlist() {
        for kind in [CallKind::Handshake, CallKind::V1Query, CallKind::V1Capabilities, CallKind::V1ExactRead] {
            assert!(kind.serves_assigned_follower());
        }
        for kind in [CallKind::Ordinary, CallKind::Action, CallKind::V1Changes, CallKind::V1Action, CallKind::ManagedCreate, CallKind::ManagedWorkload, CallKind::TxStatus] {
            assert!(!kind.serves_assigned_follower());
        }
    }

    #[test]
    fn native_routes_have_distinct_admission_verbs() {
        assert_eq!(CallKind::V1Changes.verb(false), Verb::Changes);
        assert_eq!(CallKind::V1CustodyRelease.verb(false), Verb::OriginalCustody);
        #[cfg(feature = "multi")]
        {
            assert_eq!(CallKind::AdapterWatch.verb(true), Verb::PoolAdapter);
            assert!(!CallKind::AdapterWatch.uses_unary_permit());
            assert!(CallKind::Adapter.uses_unary_permit());
            assert_eq!(CallKind::Adapter.verb(true), Verb::PoolAdapter);
        }
    }

    #[tokio::test]
    async fn routed_streaming_deadline_is_capped_before_loading_encrypted_batches() {
        use std::time::Duration;
        use rtdb_unit_store::{HeldView, ReadLease, sealing::PlaintextView};

        let plaintext = PlaintextView::new(MemoryBudget::new(1 << 20), &rtdb_testkit::TestHostClock);
        let long = plaintext.grant().await.unwrap().holding(HeldView::new(Arc::new(())),
            Some(Arc::new(ReadLease::until((tokio::time::Instant::now() + Duration::from_secs(60)).into_std(), &rtdb_testkit::TestHostClock))));
        let long = DeliveryCutoff::from(long.transport_deadline().unwrap());
        let selected = routed_answer_deadline(Some(long), true, &rtdb_testkit::TestHostClock).unwrap();
        assert!(long.covers(selected));
        assert!(!selected.covers(long));
        assert!(DeliveryCutoff::answer_window(&rtdb_testkit::TestHostClock).covers(selected));

        let short = plaintext.grant().await.unwrap().holding(HeldView::new(Arc::new(())),
            Some(Arc::new(ReadLease::until((tokio::time::Instant::now() + Duration::from_secs(5)).into_std(), &rtdb_testkit::TestHostClock))));
        let short = DeliveryCutoff::from(short.transport_deadline().unwrap());
        let selected = routed_answer_deadline(Some(short), true, &rtdb_testkit::TestHostClock).unwrap();
        assert!(short.covers(selected) && selected.covers(short));
        assert!(routed_answer_deadline(Some(long), false, &rtdb_testkit::TestHostClock).unwrap().covers(long));
    }
}
