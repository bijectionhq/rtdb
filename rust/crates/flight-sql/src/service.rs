use rtdb_native_api::action as native_action;
use rtdb_session::{ClientSession, Leased, Lookup, Registry, SessionPlacement, StoreReadLease, lease_duration};
use std::{pin::Pin, sync::Arc};
use arrow_flight::{self as flight, flight_service_server::FlightService, sql::{Any, Command, ProstMessageExt, TicketStatementQuery}};
use bytes::Bytes;
use futures::Stream;
use prost::{Message, encoding::{self as protobuf, WireType}};
use rtdb_session::auth::Authenticator;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_session::node_runtime::Node;
use rtdb_session::auth::{Clock, DatabaseAccess, SessionIdentity};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;
use rtdb_cell::delivery::{DeliveryCutoff, DeliveryGrant};
use rtdb_native_api::flight::error::{arrow, cancelled, status, unsupported};
use rtdb_native_api::flight::wire;
use crate::{FORWARDED_PEER_HEADER, FlightConfig, auth::{self, Authentication, Credentials}, server::{Binding, ServerStatus}, state::{ConnectionResource, FlightNode, Prepared, PreparedScope, TimedStoreSession, Transaction}};
use rtdb_store_api::{STORE_RELEASE_HEADER, StoreRelease};

pub(crate) mod store_drain;
use store_drain::{REQUEST_STORE_DRAIN_HEADER, STORE_DRAIN_PROOF_HEADER};

pub(crate) const CLOSE_SESSION: &str = "CloseSession";

fn routed_answer_deadline(grant: Option<DeliveryCutoff>, streaming: bool, clock: &'static dyn rtdb_types::HostClock) -> Option<DeliveryCutoff> {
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
    pub sessions: Registry<String, ClientSession<FlightNode, StoreRelease, TimedStoreSession>>,
    pub transactions: Registry<Bytes, Transaction>,
    pub prepared: Registry<Bytes, Prepared>,
    pub exact_read_slots: Arc<Semaphore>,
    pub exact_reads: Registry<Uuid, crate::v1::exact_read::ExactRead>,
    auth: Authentication,
    permits: Arc<Semaphore>,
    pub status: watch::Sender<ServerStatus>,
}

#[derive(Clone, Copy)]
enum CallKind { Ordinary, Handshake, Action, SessionClose, V1Query, V1Changes, V1Capabilities, V1ExactRead, V1Action, V1CustodyRelease, V1Appointment, ManagedCreate, ManagedWorkload, TxStatus, Store, StoreRead, StoreWriter,
    #[cfg(feature = "multi")]
    Adapter,
    #[cfg(feature = "multi")]
    StoreTimedAppend,
}

impl CallKind {
    fn requires_store_release(self) -> bool {
        match self {
            Self::Store | Self::StoreRead | Self::StoreWriter => true,
            #[cfg(feature = "multi")]
            Self::StoreTimedAppend => true,
            _ => false,
        }
    }

    fn allows_label_scope(self) -> bool {
        matches!(self, Self::Handshake | Self::V1Query | Self::V1Changes | Self::V1Capabilities | Self::V1Action | Self::SessionClose | Self::Store | Self::StoreRead | Self::V1Appointment | Self::TxStatus)
    }

    fn serves_assigned_follower(self) -> bool {
        matches!(self, Self::Handshake | Self::SessionClose | Self::V1Query | Self::V1Capabilities | Self::V1ExactRead)
    }

    fn allows_workload_root_read(self) -> bool {
        matches!(self, Self::Handshake | Self::V1Query | Self::V1Changes | Self::V1Capabilities)
    }

    fn allows_original_custody_control(self) -> bool {
        matches!(self, Self::Handshake | Self::V1CustodyRelease)
    }

    fn allows_workload_grant(self) -> bool {
        matches!(self, Self::Handshake | Self::ManagedCreate | Self::ManagedWorkload | Self::TxStatus)
    }

    /// A store grant (a placement fence or a provisioning grant) reaches only
    /// the store contract, whose actions keep it inside its scope.
    fn allows_store_grant(self) -> bool {
        matches!(self, Self::Handshake | Self::SessionClose | Self::Store | Self::StoreRead)
    }

    fn allows_funded_appointment(self) -> bool {
        matches!(self, Self::Handshake | Self::V1Capabilities | Self::V1Appointment | Self::TxStatus)
    }

    fn v1_admission_status(self, status: Status) -> Status {
        if matches!(self, Self::StoreRead) && status.code() == tonic::Code::Unauthenticated {
            return status;
        }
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
    pub session: Arc<ClientSession<FlightNode, StoreRelease, TimedStoreSession>>,
    pub minted: bool,
    pub database: String,
    pub cancellation: CancellationToken,
    admission: Arc<Admission>,
    _lease: Option<AcquiredSession>,
    _active_call: Option<Arc<dyn Send + Sync>>,
    pub(crate) store_epoch: Option<u64>,
    pub(crate) store_admission: Option<(rtdb_session::auth::ServingAdmission, Arc<rtdb_session::node_runtime::Database>)>,
    #[cfg(feature = "multi")]
    pub(crate) adapter_attachment: Option<Arc<rtdb_session::node_runtime::Database>>,
    store_read: Option<Arc<StoreReadLease>>,
    _reservation: Arc<MemoryReservation>,
    store_reply: std::sync::Mutex<Option<crate::store::StoreReplyGuard>>,
    egress: Option<Arc<crate::server::FlightEgress>>,
    routed_delivery: bool,
    #[cfg(feature = "multi")]
    isolated_watch: bool,
}
struct StoreReadBuffer {
    bytes: Bytes,
    _reader: Arc<StoreReadLease>,
}

impl AsRef<[u8]> for StoreReadBuffer {
    fn as_ref(&self) -> &[u8] { &self.bytes }
}

struct Admission { service: Service, permit: Option<OwnedSemaphorePermit> }
impl Admission {
    fn new(service: Service, permit: OwnedSemaphorePermit) -> Self { service.0.status.send_modify(|status| status.active_calls += 1); Self { service, permit: Some(permit) } }
}
impl Drop for Admission { fn drop(&mut self) { self.permit.take(); self.service.0.status.send_modify(|status| status.active_calls -= 1); self.service.publish(); } }
struct AcquiredSession { service: Service, session: Arc<ClientSession<FlightNode, StoreRelease, TimedStoreSession>> }
impl Drop for AcquiredSession { fn drop(&mut self) { self.service.0.sessions.release(&self.session.id); self.service.publish(); } }
impl Drop for Call {
    fn drop(&mut self) { self.cancellation.cancel(); self._lease.take(); }
}
impl Call {
    pub(crate) fn runtime_clock(&self) -> &'static dyn rtdb_types::HostClock { self.service.0.node.runtime_clock() }
    pub(crate) fn hold_attachment(&mut self, database: &rtdb_session::node_runtime::Database) {
        if self._active_call.is_none() {
            self._active_call = self.service.0.node.hold_active_call(database).map(Arc::from);
        }
    }

    pub(crate) fn retain_store_reply(&self, guard: crate::store::StoreReplyGuard) -> Result<(), Status> {
        let mut slot = self.store_reply.lock().map_err(|_| Status::internal("Store reply ownership is unavailable"))?;
        if slot.is_some() {
            return Err(Status::internal("An action owns one Store reply"));
        }
        *slot = Some(guard);
        Ok(())
    }

    pub(crate) fn take_store_reply(&mut self) -> Result<Option<crate::store::StoreReplyGuard>, Status> {
        Ok(self.store_reply.get_mut().map_err(|_| Status::internal("Store reply ownership is unavailable"))?.take())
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

    #[cfg(feature = "multi")]
    pub(crate) fn require_retained_store_transport(&self) -> Result<(), Status> {
        if self.isolated_watch && self.session.store_drain_enrolled && self.egress.is_some() {
            return Ok(());
        }
        Err(Status::failed_precondition("A retained Store read requires its enrolled, isolated gateway transport"))
    }

    pub(crate) fn fence_store_reply(
        &self, headers: &mut tonic::metadata::MetadataMap, deadline: DeliveryCutoff,
    ) -> Result<(), Status> {
        let egress = self.egress.as_ref().ok_or_else(|| Status::unavailable("The retained Store watch has no socket fence"))?;
        egress.restrict(deadline).map_err(|_| Status::unavailable("The retained Store watch expired before delivery"))?;
        if self.routed_delivery {
            let wire = deadline.wire_nanos().ok_or_else(|| Status::unavailable("The Store watch deadline cannot be routed"))?;
            headers.insert(crate::GATEWAY_ANSWER_DEADLINE_HEADER, wire.to_string().parse().map_err(arrow)?);
        }
        Ok(())
    }

    pub(crate) fn handoff_store_reply(&self, guard: crate::store::StoreReplyGuard) -> Result<(), Status> {
        let egress = self.egress.as_ref().ok_or_else(|| Status::unavailable("The retained Store watch has no socket fence"))?;
        egress.retain_store_reply(guard, self.store_read.clone())
            .map_err(|_| Status::unavailable("The retained Store watch expired before delivery"))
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
    pub(crate) fn retain_store_read_body(&self, bytes: Bytes) -> Bytes {
        match &self.store_read {
            Some(reader) => Bytes::from_owner(StoreReadBuffer { bytes, _reader: reader.clone() }),
            None => bytes,
        }
    }

    pub(crate) fn store_watch_public_key(&self) -> Result<[u8; 32], Status> {
        let session = Uuid::parse_str(&self.session.id).map_err(arrow)?;
        self.service.0.auth.keys.store_watch_public_key(session).map_err(status)
    }

    pub(crate) fn sign_store_watch_drained(&self) -> Result<Vec<u8>, Status> {
        let session = Uuid::parse_str(&self.session.id).map_err(arrow)?;
        self.service.0.auth.keys.sign_store_watch_drained(session).map_err(status)
    }

    pub async fn close_session(&self) {
        self.service.fence_session(&self.session);
        // Keep the closed session's identity through the normal idle bound.
        // A retry can confirm its drain without reopening admission.
        if self.minted {
            let _ = self.service.0.sessions.take(&self.session.id);
        }
        self.session.wait_store_reads().await;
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
impl rtdb_native_api::flight::exchange::ExchangeCall<rtdb_session::node_runtime::Database, rtdb_session::auth::Principal, DeliveryGrant, DeliveryCutoff> for AdapterExchangeCall {
    fn verified_credential(&self) -> bool { self.call.session.caller.verified_credential }
    fn origin(&self) -> rtdb_native_api::flight::exchange::RequestOrigin { self.origin }
    fn principal(&self) -> &Arc<rtdb_session::auth::Principal> { &self.call.session.caller.principal }
    fn database_name(&self) -> &str { &self.call.database }
    fn cancellation(&self) -> &CancellationToken { &self.call.cancellation }
    fn runtime_clock(&self) -> &'static dyn rtdb_types::HostClock { self.call.runtime_clock() }
    fn memory(&self) -> &Arc<MemoryBudget> { self.call.memory() }

    fn attachment(&mut self) -> Result<Arc<rtdb_session::node_runtime::Database>, Status> {
        let catalog = self.service.0.node.catalog();
        let database = match self.call.adapter_attachment.take() {
            Some(database) => database,
            // A name with no open database here was dropped or moved: the caller re-resolves it (SPEC §9.2).
            None => catalog.database(&self.call.database).map_err(|_| {
                self.call.error(status(rtdb_types::Anomaly::gone(format!(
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
    pub fn new(node: Node, auth: Arc<Authenticator>, config: FlightConfig, clock: Arc<dyn Clock>, cancellation: CancellationToken, status: watch::Sender<ServerStatus>, binding: Binding) -> rtdb_types::Result<Self> {
        let memory = Arc::clone(node.memory());
        let clock: Arc<dyn Fn() -> rtdb_types::Timestamp + Send + Sync> = Arc::new(move || clock.now());
        let runtime_clock = node.runtime_clock();
        let exact_reads = Registry::new(clock.clone(), memory.clone(), runtime_clock);
        Ok(Self(Arc::new(Inner { sessions: Registry::new(clock.clone(), memory.clone(), runtime_clock), transactions: Registry::new(clock.clone(), memory.clone(), runtime_clock), prepared: Registry::new(clock, memory, runtime_clock), exact_read_slots: Arc::new(Semaphore::new(64)), exact_reads, v1: Default::default(), auth: Authentication::new(auth), permits: Arc::new(Semaphore::new(config.maximum_concurrent_calls)), node, config, binding, cancellation, status })))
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
    fn fence_session(&self, session: &ClientSession<FlightNode, StoreRelease, TimedStoreSession>) {
        session.close();
        self.0.exact_reads.close_where(|read| read.session == session.id);
    }
    fn retire_session(&self, session: &ClientSession<FlightNode, StoreRelease, TimedStoreSession>) {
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
        let store_read = matches!(kind, CallKind::StoreRead);
        if self.follower_only() && (!(kind.serves_assigned_follower() || store_read)
            || request.metadata().contains_key(FORWARDED_PEER_HEADER)
            || request.metadata().contains_key(crate::GATEWAY_ANSWER_DEADLINE_HEADER))
        {
            return Err(follower_refusal());
        }
        let transport = request.extensions().get::<crate::server::FlightConnectInfo>();
        #[cfg(feature = "multi")]
        if transport.is_some_and(|transport| transport.relayed) && !matches!(kind, CallKind::Adapter) {
            return Err(Status::permission_denied("The peer relay serves adapter exchanges"));
        }
        let is_handshake = matches!(kind, CallKind::Handshake);
        #[cfg(feature = "multi")]
        let timed_store = crate::store::timed_append::requested_database_id(request.metadata())?;
        #[cfg(not(feature = "multi"))]
        let timed_store: Option<[u8; 16]> = None;
        if timed_store.is_some() && (!is_handshake || self.follower_only()
            || request.metadata().contains_key(FORWARDED_PEER_HEADER)
            || request.metadata().contains_key(crate::GATEWAY_ANSWER_DEADLINE_HEADER))
        {
            return Err(Status::invalid_argument("Timed Store enrollment requires a direct writer handshake"));
        }
        let store_access_probe = crate::store::access::probe(request.metadata(), is_handshake)?;
        if timed_store.is_some() && store_access_probe.is_some() {
            return Err(Status::invalid_argument("A timed Store handshake cannot probe access"));
        }
        let store_action = kind.requires_store_release();
        let offers_store_release = request.metadata().contains_key(STORE_RELEASE_HEADER);
        let store_handshake = is_handshake && offers_store_release;
        if store_action && offers_store_release {
            return Err(Status::invalid_argument("A store release belongs on the Flight handshake"));
        }
        let sessions = &self.0.sessions;
        let permit = Arc::clone(&self.0.permits).try_acquire_owned().map_err(|_| Status::resource_exhausted("Flight concurrent-call limit reached"))?;
        let admission = Arc::new(Admission::new(self.clone(), permit));
        let header_bytes = request.metadata().iter().try_fold(4096usize, |bytes, entry| {
            let size = match entry { tonic::metadata::KeyAndValueRef::Ascii(key, value) => wire::add(key.as_str().len(), value.as_encoded_bytes().len())?, tonic::metadata::KeyAndValueRef::Binary(key, value) => wire::add(key.as_str().len(), value.as_encoded_bytes().len())? };
            wire::add(bytes, wire::mul(size, 16)?)
        })?;
        let reservation = self.memory().reserve(wire::add(header_bytes, wire::mul(body_bytes, 32)?)?).map_err(status)?;
        let requested_database = request.metadata().get("x-xtdb-database").map(|value| value.to_str().map_err(arrow)).transpose()?;
        let follower_attachment: Option<Arc<rtdb_session::node_runtime::Database>> = None;
        #[cfg(feature = "multi")]
        let (requested_database, follower_attachment) = if let Some(follower) = self.follower() {
            (Some(follower.select(request.metadata()).map_err(rtdb_native_api::error::follower)?), Some(follower.current(&self.0.node).map_err(rtdb_native_api::error::follower)?))
        } else { (requested_database, follower_attachment) };
        #[cfg(feature = "multi")]
        let pool_adapter = matches!(kind, CallKind::Adapter)
            && self.0.config.adapter.as_ref().is_some_and(|adapter| adapter.authenticates_each_request());
        #[cfg(not(feature = "multi"))]
        let pool_adapter = false;
        let forwarded_peer = request.metadata().get(FORWARDED_PEER_HEADER);
        let admit_workload = |principal: &rtdb_session::auth::Principal, fresh_replica| {
            if let Some(grant) = principal.workload_grant() {
                grant.check_client_certificate(transport.and_then(|transport| transport.client_certificate)).map_err(status)?;
                let allowed = if pool_adapter && (grant.is_placement_fence() || grant.is_provisioning()) {
                    true
                } else if grant.is_placement_fence() {
                    matches!(kind, CallKind::Handshake | CallKind::StoreWriter)
                } else if grant.is_provisioning() || grant.is_store_grant() {
                    kind.allows_store_grant()
                } else if grant.is_serving_grant() || grant.is_feed_grant() {
                    match kind {
                        CallKind::Handshake | CallKind::SessionClose => true,
                        #[cfg(feature = "multi")]
                        CallKind::Adapter => true,
                        _ => false,
                    }
                } else if grant.is_original_custody_control() {
                    kind.allows_original_custody_control()
                } else if grant.is_funded_appointment() {
                    kind.allows_funded_appointment()
                } else if grant.is_custody_reader() {
                    matches!(kind, CallKind::Handshake | CallKind::V1Query | CallKind::V1Capabilities)
                } else if grant.is_root_reader() {
                    kind.allows_workload_root_read()
                } else {
                    kind.allows_workload_grant()
                };
                if !allowed
                    || matches!(kind, CallKind::ManagedCreate) && grant.is_assignment()
                    || matches!(kind, CallKind::ManagedWorkload | CallKind::TxStatus)
                        && !grant.is_assignment() && !grant.is_funded_appointment()
                    || self.follower_only()
                    || fresh_replica
                    || forwarded_peer.is_some()
                    || !grant.is_direct() && requested_database.is_some_and(|name| name != grant.database())
                {
                    return Err(Status::permission_denied("The credential requires its exact workload route"));
                }
            }
            Ok(())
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
        #[cfg(feature = "multi")]
        if matches!(kind, CallKind::StoreTimedAppend) && bearer.is_none() {
            return Err(auth::unauthenticated("Timed Store requires its authenticated writer bearer"));
        }
        if store_access_probe.is_some() && (bearer.or(cookie).is_some() || self.follower_only() || store_handshake) {
            return Err(Status::invalid_argument("A Store access probe requires new credentials on a placed writer route"));
        }
        if let (Some(cookie), Some(bearer)) = (cookie, bearer) { if !auth::equal(cookie.as_bytes(), bearer.as_bytes()) { return Err(auth::unauthenticated("the session cookie and bearer token name different sessions")); } }
        let (session, minted, lease, store_close) = if let Some(id) = bearer.or(cookie) {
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
            if store_handshake {
                return Err(Status::failed_precondition("A store release handshake opens a new Flight session"));
            }
            if timed_store.is_some() {
                return Err(Status::failed_precondition("A timed Store handshake opens a new Flight session"));
            }
            if session.fresh_replica && !store_read && !matches!(kind, CallKind::Action | CallKind::SessionClose | CallKind::V1Capabilities | CallKind::V1Action | CallKind::V1Appointment | CallKind::TxStatus) {
                return Err(Status::permission_denied("The fresh Flight session only admits its read route"));
            }
            if session.exact_read_only() && !matches!(kind, CallKind::SessionClose | CallKind::V1Capabilities | CallKind::V1Query) {
                return Err(Status::permission_denied("The exact-read Flight session only admits exact v1 queries"));
            }
            if let Some(raw) = credentials.raw() {
                if session.caller.mac.is_none_or(|mac| !auth::equal(&mac, &self.0.auth.keys.credential_mac(raw))) { return Err(auth::unauthenticated("these credentials aren't the ones the session was authenticated with")); }
            }
            // An enrolled Store bearer retains only the right to close its
            // own exact session after the original credential loses access.
            let store_close = matches!(kind, CallKind::SessionClose) && bearer.is_some() && session.store_release.is_some();
            if store_close && let Some(grant) = session.caller.principal.workload_grant() {
                grant.check_client_certificate(transport.and_then(|transport| transport.client_certificate)).map_err(status)?;
            }
            if !store_close {
                let verified = self.0.cancellation.run_until_cancelled(session.caller.principal.revalidate(self.0.node.now())).await.ok_or_else(cancelled)?;
                if let Err(error) = verified {
                    self.retire_session(&session);
                    return Err(auth::auth_error(error));
                }
                admit_workload(&session.caller.principal, session.fresh_replica)?;
            }
            if store_action { StoreRelease::require(session.store_release)?; }
            (session, false, Some(lease), store_close)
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
                    if store_handshake || store_action || timed_store.is_some() || store_access_probe.is_some() {
                        return Err(Status::permission_denied("The exact-read route does not serve the store contract"));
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
                    if store_handshake || store_action || timed_store.is_some() || store_access_probe.is_some() {
                        return Err(Status::permission_denied("The exact-read route does not serve the store contract"));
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
                        if store_handshake || store_action || timed_store.is_some() || store_access_probe.is_some() {
                            return Err(Status::permission_denied("The exact-read route does not serve the store contract"));
                        }
                        (Some(peer.to_string()), Some(attachment), false, true, None, Some(principal))
                    } else if let Some(peer) = verifier.verify_exact_writer(proof, &attachment).map_err(auth::auth_error)? {
                        if !is_handshake {
                            return Err(Status::permission_denied("An exact-read route requires its Flight handshake"));
                        }
                        if store_handshake || store_action || timed_store.is_some() || store_access_probe.is_some() {
                            return Err(Status::permission_denied("The exact-read route does not serve the store contract"));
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
            if let Some(expected) = store_access_probe {
                if fresh_replica {
                    return Err(rtdb_native_api::error::unsupported("store.access-probe"));
                }
                let attachment = match verified_attachment {
                    Some(attachment) => attachment,
                    None => catalog.database(placed_name()?).map_err(status)?,
                };
                return Err(crate::store::access::store_denial(&caller, &attachment, expected));
            }
            if store_action { StoreRelease::require(None)?; }
            if self.follower_only() && (!caller.verified_credential || caller.principal.label_scope().is_some()) {
                return Err(auth::unauthenticated("The assigned follower requires verified unscoped credentials"));
            }
            admit_workload(&caller.principal, fresh_replica)?;
            if let Some(scope) = caller.principal.label_scope() {
                if !kind.allows_label_scope() || fresh_replica {
                    return Err(Status::permission_denied("The credential requires the scoped RTDB v1 route"));
                }
                let database = requested_database.filter(|name| !name.is_empty())
                    .ok_or_else(|| Status::invalid_argument("A scoped credential requires x-xtdb-database"))?;
                scope.admit_database_name(database).map_err(status)?;
            }
            let placement = if let Some((name, installation, instance)) = exact_replica {
                caller.principal.authorize_database(&name, DatabaseAccess::Read).map_err(status)?;
                Some(SessionPlacement::ExactReplica { name, installation, instance })
            } else if let Some(attachment) = follower_attachment {
                caller.principal.authorize_database(attachment.name(), DatabaseAccess::Read).map_err(status)?;
                Some(SessionPlacement::catalog(attachment.name().into(), &attachment, false))
            } else if pool_adapter || caller.principal.workload_grant().is_some_and(|grant| grant.is_serving_grant() || grant.is_feed_grant()) {
                None
            } else if let Some(grant) = caller.principal.workload_grant()
                .filter(|grant| grant.is_placement_fence())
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
            #[cfg(feature = "multi")]
            let (placement, timed_store_session) = match timed_store {
                Some(database_id) => {
                    let (database, session) = self.admit_timed_store_handshake(&caller, placed_name()?, database_id).await?;
                    (Some(SessionPlacement::catalog(database.name().into(), &database, false)), Some(session))
                }
                None => (placement, None),
            };
            #[cfg(not(feature = "multi"))]
            let timed_store_session = None;
            let store_release = if store_handshake {
                if caller.principal.label_scope().is_some()
                    || caller.principal.workload_grant().is_some_and(|grant| !grant.is_store_grant() && !grant.is_placement_fence() && !grant.is_provisioning())
                    || (self.follower_only() || fresh_replica) && placement.is_none()
                {
                    return Err(Status::permission_denied("This credential or route does not serve the store contract"));
                }
                Some(StoreRelease::negotiate(request.metadata(), caller.verified_credential)?)
            } else { None };
            if timed_store.is_some() { StoreRelease::require(store_release)?; }
            let store_drain_enrolled = store_release.is_some() && caller.verified_credential && forwarded_peer.is_some()
                && {
                    let values = request.metadata().get_all(REQUEST_STORE_DRAIN_HEADER);
                    let mut values = values.iter();
                    values.next().is_some_and(|value| value == "1") && values.next().is_none()
                };
            let capacity = 1024 + placement.as_ref().map_or(0, |placement| placement.name().len());
            let session = Arc::new(ClientSession::<FlightNode, _, _>::new(Uuid::new_v4().to_string(), Arc::clone(&caller),
                placement, fresh_replica, store_release, timed_store_session, store_drain_enrolled,
                exact_resume_principal,
                self.memory().reserve(capacity).map_err(status)?));
            if pool_adapter {
                (session, false, None, false)
            } else {
            sessions.insert(session.id.clone(), Arc::clone(&session), self.0.config.session_idle_timeout,
                self.0.config.session_unclaimed_timeout, true, session.id.len()).map_err(status)?;
            let lease = AcquiredSession { service: self.clone(), session: Arc::clone(&session) };
            (session, true, Some(lease), false)
            }
        };
        if session.caller.principal.label_scope().is_some() && !kind.allows_label_scope() {
            return Err(Status::permission_denied("The credential requires the scoped RTDB v1 route"));
        }
        let requested_database = requested_database
            .or_else(|| session.caller.principal.workload_grant().filter(|grant| !grant.is_feed_grant()).map(|grant| grant.database()));
        let (database, attachment) = if store_close {
            (session.store_drain_database(requested_database)?, None)
        } else if session.caller.principal.workload_grant().is_some_and(|grant| grant.is_direct()) {
            (requested_database.unwrap_or_default().into(), None)
        } else if session.caller.principal.workload_grant().is_some_and(|grant| grant.is_feed_grant()) {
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
            attachment.serving_driver().authorize_provisioned(session.caller.principal.user_id()).map_err(status)?;
        }
        let active_call = attachment.as_deref().and_then(|attachment| self.0.node.hold_active_call(attachment)).map(Arc::from);
        let store_read = store_read.then(|| session.enter_store_read()).transpose()?;
        let delivery_route = request.metadata().get(crate::GATEWAY_ANSWER_DEADLINE_HEADER);
        let isolated_watch = delivery_route.is_some_and(|header| header == crate::ISOLATED_WATCH_FORWARD);
        let store_epoch = if store_action && session.caller.principal.workload_grant().is_some_and(|grant| grant.is_provisioning()) {
            wire::writer_epoch_header(request.metadata())?
        } else {
            None
        };
        let call = Call { service: self.clone(), session, minted, database, cancellation: self.0.cancellation.child_token(),
            store_epoch, store_admission: None,
            admission, _lease: lease, _active_call: active_call, store_read, _reservation: reservation,
            #[cfg(feature = "multi")]
            adapter_attachment: if matches!(kind, CallKind::Adapter) { attachment } else { None },
            store_reply: std::sync::Mutex::new(None),
            egress: transport.map(|transport| transport.egress.clone()),
            routed_delivery: isolated_watch || delivery_route.is_some_and(|header| header == "forward"),
            #[cfg(feature = "multi")]
            isolated_watch };
        self.publish(); Ok(call)
    }
    pub(crate) fn action_body_response(
        &self, call: Call, outcome: Result<Vec<u8>, Status>,
    ) -> Result<Response<Output<flight::Result>>, Status> {
        let result = outcome.map_err(|status| call.error(status))?;
        let charge = call
            .reserve(result.len())
            .map_err(|status| call.error(rtdb_native_api::error::map_status(status)))?;
        let body = call.retain_store_read_body(rtdb_native_api::flight::wire::retain(result, charge));
        let mut call = call;
        if let Some(guard) = call.take_store_reply()? {
            return self.store_reply_stream(call, guard, body);
        }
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
    plaintext: rtdb_cell::delivery::AnswerRead,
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
        let call = self.call_with_kind(&request, 0, CallKind::Handshake).await?;
        let release = if call.minted { call.session.store_release } else { None };
        let drain_proof = if call.minted && call.session.store_drain_enrolled {
            let session = Uuid::parse_str(&call.session.id).map_err(arrow)?;
            let mut proof: tonic::metadata::MetadataValue<_> =
                self.0.auth.keys.issue_store_drain(session, &call.database).parse().map_err(arrow)?;
            proof.set_sensitive(true);
            Some(proof)
        } else { None };
        let retained_basis_append = call.minted && call.session.caller.verified_credential
            && call.session.caller.principal.label_scope().is_none()
            && call.session.caller.principal.workload_grant().is_none()
            && !call.session.fresh_replica && !self.follower_only();
        let fenced_append = call.minted && call.session.caller.verified_credential
            && call.session.caller.principal.label_scope().is_none()
            && call.session.caller.principal.workload_grant().is_none_or(|grant| grant.is_store_grant() || grant.is_placement_fence())
            && !call.session.fresh_replica && !self.follower_only();
        let fenced_purge = retained_basis_append && self.supports_store_purge_floor(&call).await;
        let owned_store = retained_basis_append && self.admits_owned_store_handshake(&call).await;
        let address_closes = owned_store && crate::store::ADDRESS_CLOSE_PROVIDER_READY;
        #[cfg(feature = "multi")]
        let timed_append = call.session.timed_store.as_ref().map(|session| session.database_id);
        #[cfg(feature = "multi")]
        let version_hold = call.minted && self.supports_store_version_holds(&call).await;
        let exact_resume_principal = if call.minted && call.session.exact_read_only() {
            call.session.exact_resume_principal.clone()
        } else { None };
        let mut reply = result_stream(call, Vec::new())?;
        #[cfg(feature = "multi")]
        if let Some(database_id) = timed_append {
            reply.metadata_mut().insert(rtdb_store_api::action::TIMED_APPEND_CAPABILITY, tonic::metadata::MetadataValue::from_static("1"));
            reply.metadata_mut().insert_bin(
                crate::store::timed_append::DATABASE_ID_HEADER,
                tonic::metadata::MetadataValue::from_bytes(&database_id),
            );
        }
        if retained_basis_append {
            reply.metadata_mut().insert("x-rtdb-store-retained-basis", tonic::metadata::MetadataValue::from_static("1"));
        }
        if fenced_append {
            reply.metadata_mut().insert("x-rtdb-claim-alternative", tonic::metadata::MetadataValue::from_static("1"));
            reply.metadata_mut().insert("x-rtdb-store-bound-group", tonic::metadata::MetadataValue::from_static("1"));
            reply.metadata_mut().insert(rtdb_store_api::action::CLOSE_RECEIPT_HEADER, tonic::metadata::MetadataValue::from_static("1"));
        }
        if address_closes {
            use rtdb_store_api::action::{ADDRESS_CLOSE_CAPABILITY, FACT_CLOSE_CAPABILITY, GROUPED_CLOSE_CAPABILITY};
            use crate::store::FACT_CLOSE_PROVIDER_READY;
            let metadata = reply.metadata_mut();
            metadata.insert(ADDRESS_CLOSE_CAPABILITY, tonic::metadata::MetadataValue::from_static("1"));
            metadata.insert(GROUPED_CLOSE_CAPABILITY, tonic::metadata::MetadataValue::from_static("1"));
            if FACT_CLOSE_PROVIDER_READY {
                metadata.insert(FACT_CLOSE_CAPABILITY, tonic::metadata::MetadataValue::from_static("1"));
            }
        }
        if owned_store {
            reply.metadata_mut().insert(rtdb_store_api::action::READMISSION_EPOCH_SEEDS_CAPABILITY,
                tonic::metadata::MetadataValue::from_static("1"));
        }
        if fenced_purge {
            reply.metadata_mut().insert(rtdb_store_api::action::PURGE_WRITER_HEADER, tonic::metadata::MetadataValue::from_static("2"));
        }
        #[cfg(feature = "multi")]
        if version_hold {
            reply.metadata_mut().insert(rtdb_store_api::action::HOLD_VERSION_HEADER, tonic::metadata::MetadataValue::from_static("5"));
            reply.metadata_mut().insert(rtdb_store_api::action::READ_HOLD_HEADER, tonic::metadata::MetadataValue::from_static("1"));
            reply.metadata_mut().insert(rtdb_store_api::action::READ_WINDOW_HEADER, tonic::metadata::MetadataValue::from_static("1"));
            reply.metadata_mut().insert(rtdb_store_api::action::RANK_HOLD_HEADER, tonic::metadata::MetadataValue::from_static("1"));
        }
        if let Some(release) = release {
            reply.metadata_mut().insert(STORE_RELEASE_HEADER, release.metadata());
            reply.metadata_mut().insert(rtdb_store_api::action::WRITER_FENCE_HEADER, tonic::metadata::MetadataValue::from_static("2"));
        }
        if let Some(proof) = drain_proof {
            reply.metadata_mut().insert(STORE_DRAIN_PROOF_HEADER, proof);
        }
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
        use rtdb_store_api::action::{STORE_EXCHANGE_HEADER, TIMED_APPEND_VERSION};
        if request.metadata().contains_key(STORE_EXCHANGE_HEADER) {
            let versions = request.metadata().get_all(STORE_EXCHANGE_HEADER);
            let mut versions = versions.iter();
            if !versions.next().is_some_and(|version| version == TIMED_APPEND_VERSION)
                || versions.next().is_some()
                || request.metadata().contains_key(FORWARDED_PEER_HEADER)
                || request.metadata().contains_key(crate::GATEWAY_ANSWER_DEADLINE_HEADER)
            {
                return Err(unsupported());
            }
            #[cfg(feature = "multi")]
            {
                let kind = CallKind::StoreTimedAppend;
                let call = self.call_with_kind(&request, 0, kind).await.map_err(|status| kind.v1_admission_status(status))?;
                return self.timed_store_exchange(call, request.into_inner()).await;
            }
            #[cfg(not(feature = "multi"))]
            return Err(unsupported());
        }
        #[cfg(feature = "multi")]
        if let Some(adapter) = &self.0.config.adapter
            && adapter.enabled()
            && matches!(&self.0.binding, Binding::Ordinary)
            && !self.0.config.store_only
        {
            let call = rtdb_types::boxed(|| self.call_with_kind(&request, 0, CallKind::Adapter)).await?;
            let origin = request.extensions().get::<crate::server::FlightConnectInfo>().map(|transport| {
                rtdb_native_api::flight::exchange::RequestOrigin {
                    certificate: transport.client_certificate, remote: transport.peer.remote_addr(), relayed: transport.relayed,
                }
            }).unwrap_or_default();
            let context = AdapterExchangeCall { service: self.clone(), call, origin };
            return rtdb_types::boxed(|| adapter.exchange(Box::new(context), request)).await;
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
        let store_enabled = !call.session.fresh_replica
            && call.session.caller.principal.label_scope().is_none();
        let purge_enabled = store_enabled && self.supports_store_purge_floor(&call).await;
        #[cfg(feature = "multi")]
        let hold_enabled = store_enabled && self.supports_store_version_holds(&call).await;
        #[cfg(not(feature = "multi"))]
        let hold_enabled = false;
        result_stream(call, actions.into_iter().chain(native_action::ACTIONS.into_iter()
            .filter(|name| !matches!(*name, native_action::MANAGED_WORKLOAD | native_action::OPEN_EXACT_READ | native_action::CLOSE_EXACT_READ)))
            .chain(rtdb_store_api::action::actions(cfg!(feature = "multi")).filter(|name| store_enabled
                && (*name != rtdb_store_api::action::PURGE_FLOOR || purge_enabled)
                && (*name != rtdb_store_api::action::HOLD_VERSION || hold_enabled)))
            .map(|name| Ok(flight::ActionType { r#type: name.into(), description: name.into() })).collect())
    }
    async fn get_flight_info(&self, request: Request<flight::FlightDescriptor>) -> Result<Response<flight::FlightInfo>, Status> {
        let call = self.call(&request, request.get_ref().encoded_len()).await?;
        let descriptor = request.into_inner(); let cmd = command(&descriptor.cmd).map_err(|error| call.error(error))?;
        let work = async {
            let (schema, ticket) = match cmd {
                Command::CommandStatementQuery(command) => { let connection = self.tx_or_session(&call, command.transaction_id.as_ref()).await?; rtdb_types::boxed(|| self.query_info(&call, connection, command.transaction_id.as_ref(), &command.query, None, None)).await? }
                Command::CommandPreparedStatementQuery(command) => { let prepared = self.prepared(&call, &command.prepared_statement_handle)?; let params = prepared.params.lock().expect("parameters lock").clone(); let connection = self.scoped(&call, &prepared.scope).await?; let transaction = match &prepared.scope { PreparedScope::Transaction(handle) => Some(handle), PreparedScope::Session(_) => None }; rtdb_types::boxed(|| self.query_info(&call, connection, transaction, &prepared.sql, prepared.plan.as_ref(), params)).await? }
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
            if self.0.config.store_only {
                return Err(Status::unimplemented("This listener serves rtdb.store.v1, not rtdb.v1 queries"));
            }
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
            Command::TicketStatementQuery(ticket) => rtdb_types::boxed(|| self.query_stream(call, ticket.statement_handle)).await,
            command => self.metadata_stream(call, command).await,
        }
    }
    async fn do_put(&self, request: Request<Streaming<flight::FlightData>>) -> Result<Response<Self::DoPutStream>, Status> {
        let call = self.call(&request, 0).await?;
        rtdb_types::boxed(|| self.upload(call, request.into_inner())).await
    }
    async fn do_action(&self, request: Request<flight::Action>) -> Result<Response<Self::DoActionStream>, Status> {
        let name = request.get_ref().r#type.as_str();
        let drain_proof = self.store_drain_proof(&request)?;
        if native_action::requests_funded_offer(name) {
            return Err(rtdb_native_api::error::funding_kernel_unavailable());
        }
        let store = rtdb_store_api::action::actions(cfg!(feature = "multi")).any(|action| action == name);
        if native_action::is_action(name) || store {
            if self.0.config.store_only && name != native_action::TRANSACT && !store_only_admits(name) {
                return Err(Status::unimplemented(format!("This listener serves rtdb.store.v1, not {name}")));
            }
            let kind = match name {
                native_action::CAPABILITIES => CallKind::V1Capabilities,
                native_action::OPEN_EXACT_READ | native_action::CLOSE_EXACT_READ => CallKind::V1ExactRead,
                native_action::MANAGED_CREATE => CallKind::ManagedCreate,
                native_action::MANAGED_WORKLOAD => CallKind::ManagedWorkload,
                native_action::TX_STATUS => CallKind::TxStatus,
                native_action::CUSTODY_RELEASE => CallKind::V1CustodyRelease,
                native_action::TRANSACT => CallKind::V1Appointment,
                name if rtdb_store_api::action::is_reader_action(name) => CallKind::StoreRead,
                name if rtdb_store_api::action::is_writer_action(name) => CallKind::StoreWriter,
                _ if store => CallKind::Store,
                _ => CallKind::V1Action,
            };
            let call = self.call_with_kind(&request, request.get_ref().encoded_len(), kind)
                .await.map_err(|status| kind.v1_admission_status(status))?;
            let action = request.into_inner();
            if store {
                return rtdb_types::boxed(|| self.serve_store_action(call, action)).await;
            }
            return rtdb_types::boxed(|| self.v1_action(call, action)).await;
        }
        let kind = CallKind::action(name);
        let admitted = rtdb_types::boxed(|| self.call_with_kind(&request, request.get_ref().encoded_len(), kind)).await;
        let call = match admitted {
            Ok(call) => call,
            Err(error) => {
                if let Some(proof) = drain_proof
                    && let Some(reply) = self.confirm_forgotten_store_drain(&proof)?
                {
                    return Ok(reply);
                }
                return Err(error);
            }
        };
        rtdb_types::boxed(|| self.action(call, request.into_inner())).await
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
    use super::{Any, CallKind, DeliveryCutoff, MemoryBudget, TicketStatementQuery, query_ticket, routed_answer_deadline, session_error, wire};
    use arrow_flight::sql::ProstMessageExt;
    use bytes::Bytes;
    use prost::Message;
    use std::sync::Arc;
    use tonic::{Code, Status};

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
    fn store_readers_distinguish_bearer_loss_from_refused_admission() {
        let map = |status| CallKind::StoreRead.v1_admission_status(status).code();
        for message in ["unknown session", "session expired"] {
            assert_eq!(map(session_error(true, message)), Code::Unauthenticated);
        }
        assert_eq!(map(Status::permission_denied("refused")), Code::PermissionDenied);
        assert_eq!(CallKind::Store.v1_admission_status(session_error(true, "unknown session")).code(),
            Code::PermissionDenied);
    }

    #[test]
    fn label_scope_is_only_admitted_to_v1_and_handshake() {
        for kind in [CallKind::Handshake, CallKind::V1Query, CallKind::V1Changes, CallKind::V1Capabilities, CallKind::V1Action, CallKind::TxStatus] {
            assert!(kind.allows_label_scope());
        }
        for kind in [CallKind::Ordinary, CallKind::Action, CallKind::ManagedCreate, CallKind::ManagedWorkload] {
            assert!(!kind.allows_label_scope());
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
    fn workload_root_reader_has_a_read_only_allowlist() {
        for kind in [CallKind::Handshake, CallKind::V1Query, CallKind::V1Changes, CallKind::V1Capabilities] {
            assert!(kind.allows_workload_root_read());
        }
        for kind in [CallKind::Ordinary, CallKind::Action,
            CallKind::V1Action, CallKind::ManagedWorkload,
            CallKind::ManagedCreate, CallKind::TxStatus] {
            assert!(!kind.allows_workload_root_read());
        }
    }

    #[test]
    fn workload_scope_has_a_positive_managed_action_allowlist() {
        for kind in [CallKind::Handshake, CallKind::ManagedCreate, CallKind::ManagedWorkload, CallKind::TxStatus] {
            assert!(kind.allows_workload_grant());
        }
        for kind in [CallKind::Ordinary, CallKind::Action, CallKind::V1Query, CallKind::V1Changes, CallKind::V1Capabilities, CallKind::V1Action] {
            assert!(!kind.allows_workload_grant());
        }
    }

    #[cfg(feature = "multi")]
    #[test]
    fn no_workload_grant_reaches_the_adapters_lifecycle_drop() {
        let adapter = CallKind::Adapter;
        assert!(!adapter.allows_workload_grant());
        assert!(!adapter.allows_store_grant());
        assert!(!adapter.allows_funded_appointment());
        assert!(!adapter.allows_original_custody_control());
        assert!(!adapter.allows_workload_root_read());
    }

    #[test]
    fn funded_appointment_calls_have_a_separate_positive_allowlist() {
        for kind in [CallKind::Handshake, CallKind::V1Capabilities, CallKind::V1Appointment, CallKind::TxStatus] {
            assert!(kind.allows_funded_appointment());
        }
        for kind in [CallKind::Ordinary, CallKind::Action, CallKind::V1Query,
            CallKind::V1Changes, CallKind::V1Action, CallKind::V1CustodyRelease,
            CallKind::ManagedCreate, CallKind::ManagedWorkload] {
            assert!(!kind.allows_funded_appointment());
        }
        assert!(!CallKind::V1Appointment.allows_workload_grant());
    }

    #[test]
    fn original_control_is_separate_from_workload_routes() {
        for kind in [CallKind::Handshake, CallKind::V1CustodyRelease] {
            assert!(kind.allows_original_custody_control());
        }
        for kind in [CallKind::Ordinary, CallKind::Action, CallKind::V1Query,
            CallKind::V1Changes, CallKind::V1Capabilities, CallKind::V1Action, CallKind::ManagedCreate,
            CallKind::ManagedWorkload, CallKind::TxStatus] {
            assert!(!kind.allows_original_custody_control());
        }
        let release = CallKind::V1CustodyRelease;
        assert!(!release.allows_label_scope());
        assert!(!release.allows_workload_grant());
        assert!(!release.allows_workload_root_read());
        assert!(!release.serves_assigned_follower());
    }

    #[tokio::test]
    async fn routed_streaming_deadline_is_capped_before_loading_encrypted_batches() {
        use std::time::Duration;
        use rtdb_keys::storage::{HeldView, ReadLease, sealing::PlaintextView};

        let plaintext = PlaintextView::new(MemoryBudget::new(1 << 20), &rtdb_testkit::TestHostClock);
        let long = plaintext.grant().await.unwrap().holding(HeldView::recovery(Arc::new(())),
            Some(Arc::new(ReadLease::until((tokio::time::Instant::now() + Duration::from_secs(60)).into_std(), &rtdb_testkit::TestHostClock))));
        let long = DeliveryCutoff::from(long.transport_deadline().unwrap());
        let selected = routed_answer_deadline(Some(long), true, &rtdb_testkit::TestHostClock).unwrap();
        assert!(long.covers(selected));
        assert!(!selected.covers(long));
        assert!(DeliveryCutoff::answer_window(&rtdb_testkit::TestHostClock).covers(selected));

        let short = plaintext.grant().await.unwrap().holding(HeldView::recovery(Arc::new(())),
            Some(Arc::new(ReadLease::until((tokio::time::Instant::now() + Duration::from_secs(5)).into_std(), &rtdb_testkit::TestHostClock))));
        let short = DeliveryCutoff::from(short.transport_deadline().unwrap());
        let selected = routed_answer_deadline(Some(short), true, &rtdb_testkit::TestHostClock).unwrap();
        assert!(short.covers(selected) && selected.covers(short));
        assert!(routed_answer_deadline(Some(long), false, &rtdb_testkit::TestHostClock).unwrap().covers(long));
    }
}

/// The v1 actions a store-only listener serves: the ordered-bytes store and
/// deployment administration.
fn store_only_admits(name: &str) -> bool {
    rtdb_store_api::action::actions(cfg!(feature = "multi")).any(|action| action == name) || native_action::is_admin_action(name)
}

#[cfg(test)]
mod store_only_tests {
    use super::*;
    use rtdb_native_api::action::{CAPABILITIES, CUSTODY_RELEASE, MANAGED_CREATE, MANAGED_WORKLOAD, TX_STATUS};

    #[test]
    fn release_checked_readers_admit_only_the_store_read_actions() {
        let actions = rtdb_store_api::action::actions(cfg!(feature = "multi"))
            .filter(|name| rtdb_store_api::action::is_reader_action(name))
            .collect::<Vec<_>>();
        assert_eq!(actions, [rtdb_store_api::action::READ, rtdb_store_api::action::WATCH, rtdb_store_api::action::CHANGED_KEYS, rtdb_store_api::action::RANK, rtdb_store_api::action::READ_WRITER_HANDOFF]);
    }

    #[test]
    fn a_store_only_listener_admits_the_store_and_administration_alone() {
        for action in [rtdb_store_api::action::READ, rtdb_store_api::action::APPEND, rtdb_store_api::action::WATCH, rtdb_store_api::action::STORAGE_SIZES, MANAGED_CREATE, rtdb_native_api::deployment::DELETE, rtdb_native_api::deployment::RECLAIM_KEYS] {
            assert!(store_only_admits(action), "{action}");
        }
        for action in [CAPABILITIES, TX_STATUS, MANAGED_WORKLOAD, "rtdb.v1.Transact", CUSTODY_RELEASE] {
            assert!(!store_only_admits(action), "{action}");
        }
    }
}
