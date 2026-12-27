//! The passive tonic gRPC service `rtdb.v1.Rtdb` (Pass N §3.3): native SQL reads, transactions, receipt reads and the
//! change feed, through the session, served on the pool's one HTTP/2 listener behind the shared admission
//! ([`rtdb_grpc::admission`]).
//!
//! Each RPC reads its admitted caller from the request extensions, binds the call to the database its typed `database`
//! field names, and admits it through [`ServiceAdmission`] on this node's catalog. A query naming a
//! database this node does not write is read on an enrolled exact replica ([`ExactReplicaResolver`]). Every answer frame
//! is handed to the connection's answer egress under its delivery grant.

use rtdb_grpc_flight::arrow::{self as wire, frames};
use rtdb_grpc::status;
use std::{
    collections::VecDeque,
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};

use arrow_flight::FlightData;
use bytes::Bytes;
use futures::Stream;
use prost::Message;
use rtdb_auth::{AnswerRelease, Principal, Right};
use rtdb_trust::principal::{ROW_VISIBILITY, require_unrestricted_read};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_delivery::egress::StreamEgress;
use rtdb_database::delivery::{DeliveryCutoff, DeliveryGrant, egress::{AdmitAnswer, routed_answer_cutoff}};
use logkeeper_effects::{Monotonic, WallClock};
use rtdb_grpc::admission::{self as admission, AdmittedRoutes, Route};
use rtdb_grpc::origin::DELEGATION_HEADER;
use rtdb_session::connection::{Caller, CallerOwner};
use rtdb_session::host::SessionHost;
use rtdb_session::key_births::{require_home, settle_origin};
use rtdb_database::transaction::native_receipt;
use rtdb_session::node_runtime::{Database, Node};
use rtdb_session::{Admitted, NativeWrite, PreparedSql, ReplicaAdmission, ServiceAdmission, SharedPlans, StatementOptions, StatementAdmission};
use rtdb_value::{ending::WriteState, error::{Anomaly, Code, Key, Result as ValueResult, WriteEnd}, logical::LogicalType};
use rtdb_wire::session::v1::Capabilities;
use tokio_util::sync::CancellationToken;
use tonic::{
    Request, Response, Status,
    body::Body,
    metadata::MetadataMap,
    server::{Grpc, NamedService, ServerStreamingService, UnaryService},
};
use tower::Service;
use uuid::Uuid;

use rtdb_wire::v1 as proto;

use crate::{
    grpc::{
        native_capabilities, native_paths,
        replica::{ExactReplicaAttachment, ExactReplicaResolver},
        request_codec::RequestCodec,
    },
    transact::{self, decode_retry_key, require_main_source},
};

#[path = "session_service_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod session_service_step;
use session_service_step::{Asked, Method as Called};

pub(crate) const MAX_CHANGE_GROUPS: u32 = 256;
pub(crate) const MAX_WAIT: Duration = Duration::from_secs(30);

/// How many prepared statements the service keeps.
const PLANS_KEPT: usize = 32;

pub type Output<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

/// One admitted `rtdb.v1` call: its caller, the database its request names, and the memory, cancellation and answer
/// egress it runs under.
pub struct NativeCall {
    pub(crate) lane: rtdb_budget::traffic_lane::TrafficLane,
    pub caller: Arc<Caller<Principal>>,
    pub database: String,
    pub cancellation: CancellationToken,
    admitted: admission::Admitted,
    egress: Arc<StreamEgress>,
    reservation: Arc<MemoryReservation>,
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
}

impl NativeCall {
    /// The call `admitted` makes on `database`, charging its `request_bytes` request to the call's memory scope.
    fn new(lane: rtdb_budget::traffic_lane::TrafficLane, admitted: admission::Admitted, egress: Arc<StreamEgress>, database: String, request_bytes: usize, node: &Node) -> Result<Self, Status> {
        if database.is_empty() {
            return Err(status::incorrect("An rtdb.v1 request names its database"));
        }
        let reservation = admitted.memory()
            .reserve(session_service_step::request_charge(request_bytes))
            .map_err(rtdb_wire::grpc::anomaly)?;
        let owner = rtdb_effects::entropy::uuid_from(node.entropy().as_ref())
            .map_err(|_| rtdb_wire::grpc::anomaly(rtdb_value::errors::entropy_failed()))?;
        let caller = Arc::new(Caller {
            owner: CallerOwner::Authenticated(Uuid::from_bytes(owner)),
            principal: Arc::clone(admitted.principal()),
            mac: None,
        });
        Ok(Self {
            lane,
            caller,
            database,
            cancellation: admitted.cancellation().clone(),
            admitted,
            egress,
            reservation,
            monotonic: node.monotonic(),
            wall: Arc::clone(node.clock()),
        })
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> {
        self.admitted.memory()
    }

    pub fn request_reservation(&self) -> Arc<MemoryReservation> {
        Arc::clone(&self.reservation)
    }

    pub fn retain_request_bytes(&self, bytes: impl Into<Bytes>) -> Bytes {
        wire::retain(bytes, self.request_reservation())
    }

    /// The response headers of an answer whose first frame's custody ends at `custody`, and the routed cutoff every
    /// frame of it is fenced by when a gateway routes the call's answers.
    /// A routed answer carries the keeper witness of a fresh round of `database`, the database it reads, with the
    /// cutoff's window capped from its floor (Lean `Logkeeper.WitnessedTime.Relay`); an answer with no database here
    /// to witness it (an exact replica's) is refused when routed.
    pub async fn delivery_headers(
        &self,
        custody: Option<DeliveryCutoff>,
        streaming: bool,
        database: Option<&rtdb_database::serving::HostedDatabase>,
    ) -> Result<(MetadataMap, Option<DeliveryCutoff>), Status> {
        let cutoff = if self.admitted.routed_delivery() {
            routed_answer_cutoff(custody, streaming, Arc::clone(&self.monotonic), Arc::clone(&self.wall))
        } else {
            None
        };
        let mut headers = MetadataMap::new();
        if let Some(cutoff) = &cutoff {
            let database = database.ok_or_else(|| Status::unavailable("The answer has no keeper witness to route"))?;
            let witness = database.relay_witness(cutoff).await.map_err(rtdb_wire::grpc::anomaly)?;
            let wire = rtdb_database::delivery::relay_witness_header(&witness)
                .parse().map_err(|_| Status::internal("Invalid relay witness"))?;
            headers.insert(DELEGATION_HEADER, wire);
        }
        Ok((headers, cutoff))
    }

    /// Hands one answer frame to the connection's answer egress under `grant`, consuming the `release` authority for
    /// it, and, on a routed call, under `cutoff`.
    pub fn handoff(&self, grant: DeliveryGrant, release: AnswerRelease, cutoff: Option<DeliveryCutoff>) -> Result<(), Status> {
        self.egress.admit(grant, release, cutoff).map_err(rtdb_wire::grpc::anomaly)
    }

    /// Runs `work` until the call is cancelled.
    pub(crate) async fn run<T>(&self, work: impl Future<Output = Result<T, Status>>) -> Result<T, Status> {
        self.cancellation.run_until_cancelled(work).await.ok_or_else(|| Status::cancelled("The rtdb.v1 call was cancelled"))?
    }
}

/// Bounded LRU cache of prepared read-only statements for the native gRPC service.
#[derive(Default)]
pub(crate) struct ReadPlanCache(Mutex<VecDeque<(Uuid, PreparedSql)>>);

impl ReadPlanCache {
    pub(crate) fn prepare(
        &self,
        scope: Uuid,
        sql: &str,
        context: &StatementAdmission,
        types: &[LogicalType],
        plans: Option<&Arc<SharedPlans>>,
    ) -> ValueResult<PreparedSql> {
        {
            let mut cached = self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(index) = cached.iter().position(|(name, plan)| {
                session_service_step::plan_answers(*name == scope, plan.source() == sql, plan.parameter_types() == types)
            }) && let Some(entry) = cached.remove(index) {
                let plan = entry.1.clone().with_plan_cache(plans);
                cached.push_back(entry);
                return Ok(plan);
            }
        }
        let prepared = prepare_read(sql, context, types, plans)?;
        let mut cached = self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if session_service_step::plans_full(cached.len(), PLANS_KEPT) {
            cached.pop_front();
        }
        cached.push_back((scope, prepared.clone()));
        Ok(prepared)
    }
}

fn prepare_read(
    sql: &str,
    context: &StatementAdmission,
    types: &[LogicalType],
    plans: Option<&Arc<SharedPlans>>,
) -> ValueResult<PreparedSql> {
    let prepared = context.binding().prepare(StatementOptions::in_public().typed(types), sql, plans)?;
    if !session_service_step::is_query(prepared.is_dml(), prepared.selects_read_settings()) {
        return Err(Anomaly::from_code(crate::errors::RTDB_INVALID_REQUEST, "Query requires read-only SQL and uses Source for its read settings"));
    }
    Ok(prepared)
}

/// The passive tonic service of `rtdb.v1.Rtdb`, through the session on this node's catalog. The listener serves it only
/// behind its admission ([`rtdb_grpc::admission::AdmissionLayer::admit`]).
#[derive(Clone)]
pub struct NativeService {
    pub(crate) sessions: SessionHost,
    pub(crate) plans: Arc<ReadPlanCache>,
    pub(crate) page_token_ttl: Duration,
    pub(crate) exact_replicas: Option<Arc<dyn ExactReplicaResolver>>,
    admission: ServiceAdmission,
}

impl NativeService {
    /// The service over `sessions`, the node's session host.
    pub fn new(sessions: SessionHost, page_token_ttl: Duration) -> Self {
        let admission = ServiceAdmission::new(sessions.node().clone());
        Self {
            sessions,
            plans: Arc::new(ReadPlanCache::default()),
            page_token_ttl,
            exact_replicas: None,
            admission,
        }
    }

    /// The node whose sessions this service serves.
    pub(crate) fn node(&self) -> &Node {
        self.sessions.node()
    }

    /// Reads a database this node does not write on the exact replica `resolver` enrolls under its name.
    pub fn with_exact_replicas(mut self, resolver: Arc<dyn ExactReplicaResolver>) -> Self {
        self.exact_replicas = Some(resolver);
        self
    }

    pub async fn v1_transact(&self, call: &NativeCall, mut request: proto::TransactRequest) -> Result<proto::Receipt, WriteEnd> {
        let issued = decode_retry_key(request.retry_key.as_ref()).map_err(|status| status::refused_write(status, Key::Absent))?;
        let key = issued.native_ledger_key();
        let client_admission_tag = request.client_admission_tag.take().as_ref()
            .map(rtdb_domain::admission::client_tag::ClientAdmissionTag::try_from).transpose()
            .map_err(unasked)?;
        let (uses_erasure, right) = asked_right(&request);
        if uses_erasure {
            call.caller.principal.require_erasure(&call.database).map_err(unasked)?;
        }
        let database = self.wire_attachment(call, right).map_err(unasked_status)?;
        let admitted = self.admit_attached(call, &database, right).map_err(unasked_status)?;
        let request = transact::request(
            request,
            client_admission_tag,
            call.memory(),
            &|kind, table, name, columns, partition_columns, options| {
                database.validate_index_spec(kind, table, name, columns, partition_columns, options)
            },
        ).map_err(unasked_status)?;
        let anchor = request.anchor.clone();
        let transaction = NativeWrite::from_request(request, call.request_reservation()).map_err(unasked)?;
        // Bind-then-admit: the key's original birth is fixed before the writer can admit anything under it.
        if let Some(births) = self.node().key_births() {
            let origin = births.bind(&call.caller.principal, &key, database.database_id(), anchor.as_ref()).await
                .map_err(unasked)?;
            let recorded = admitted.recorded(&key, anchor.as_ref(), Some(&transaction));
            if let Some(receipt) = settle_origin(origin, births.as_ref(), &call.caller.principal, &key, recorded).await?
            {
                admitted.check_still_attached().map_err(WriteEnd::behind)?;
                return transact::receipt(&issued, native_receipt(receipt));
            }
        } else {
            require_home(anchor.as_ref()).map_err(unasked)?;
        }
        let receipt = admitted.transact(transaction).await?;
        transact::receipt(&issued, receipt)
    }

    /// The receipt under a key. No refusal here says whether the key was used: a caller who may not ask hears what one hears
    /// whose key nobody has looked up yet.
    pub async fn v1_tx_status(
        &self,
        call: &NativeCall,
        mut request: proto::TxStatusRequest,
    ) -> Result<proto::Receipt, WriteEnd> {
        let issued = decode_retry_key(request.retry_key.as_ref()).map_err(|status| status::refused_write(status, Key::Absent))?;
        let key = issued.native_ledger_key();
        let anchor = transact::status_anchor(&mut request, call.memory()).map_err(unasked_status)?;
        let database = self.wire_attachment(call, Right::Write).map_err(unasked_status)?;
        let admitted = self.admit_attached(call, &database, Right::Write).map_err(unasked_status)?;
        if let Some(births) = self.node().key_births() {
            let origin = births.resolve(&call.caller.principal, &key, database.database_id(), anchor.as_ref()).await
                .map_err(unasked)?;
            let recorded = admitted.recorded(&key, anchor.as_ref(), None);
            if let Some(receipt) = settle_origin(origin, births.as_ref(), &call.caller.principal, &key, recorded).await?
            {
                admitted.check_still_attached().map_err(WriteEnd::behind)?;
                return transact::receipt(&issued, native_receipt(receipt));
            }
        } else {
            require_home(anchor.as_ref()).map_err(unasked)?;
        }
        let receipt = admitted.tx_status(key, anchor).await?;
        transact::receipt(&issued, receipt)
    }

    pub(crate) fn wire_database(
        &self,
        call: &NativeCall,
        layer: proto::Layer,
        right: Right,
    ) -> Result<Arc<Database>, Status> {
        require_main_source(layer)?;
        self.wire_attachment(call, right)
    }

    /// Resolves the name through the same admission used by sessions, before returning an attachment.
    pub(crate) fn wire_attachment(
        &self,
        call: &NativeCall,
        right: Right,
    ) -> Result<Arc<Database>, Status> {
        self.admission.resolve_and_check(&call.caller.principal, &call.database, right, &call.cancellation)
            .map_err(rtdb_wire::grpc::anomaly)
    }

    pub(crate) fn admit_attached<'a>(
        &'a self,
        call: &'a NativeCall,
        database: &'a Arc<Database>,
        right: Right,
    ) -> Result<Admitted<'a>, Status> {
        self.admission.admit_database(&call.caller, database, right, &call.cancellation)
            .map_err(rtdb_wire::grpc::anomaly)
    }

    pub(crate) fn check_attachment(&self, call: &NativeCall, database: &Arc<Database>) -> Result<(), Status> {
        rtdb_session::check_attachment(&call.caller.principal, database, self.node(), &call.cancellation)
            .map_err(rtdb_wire::grpc::anomaly)
    }

    /// The exact replica enrolled under the database `call` names; a replica no longer enrolled has moved.
    pub(crate) fn exact_replica(&self, call: &NativeCall) -> Option<ExactReplicaAttachment> {
        self.exact_replicas
            .as_ref()
            .and_then(|resolver| resolver.resolve(&call.database))
    }

    pub(crate) fn admit_exact_replica<'a>(
        &'a self, call: &'a NativeCall, replica: &'a ExactReplicaAttachment,
    ) -> Result<ReplicaAdmission<'a>, Status> {
        let target = &replica.target;
        if target.database != call.database {
            return Err(rtdb_wire::grpc::anomaly(rtdb_session::admission::catalog_not_admitted()));
        }
        let scope = self.admission.admit_exact_replica(&call.caller.principal, target, &call.cancellation)
            .map_err(rtdb_wire::grpc::anomaly)?;
        if target.id != replica.read.database_id() || target.birth_key.is_empty()
            || replica.read.capability_scope() != Some((target.pool.as_str(), target.birth_key.as_slice()))
            || self.node().catalog().database(&call.database).is_ok()
        {
            return Err(status::map_status(placement_changed()));
        }
        let all_labels = matches!(call.caller.principal.labels_on(&target.database), rtdb_auth::LabelCoverage::All);
        if !session_service_step::sees_every_row(all_labels, require_unrestricted_read(scope.reader_scope()).is_ok()) {
            return Err(status::unsupported(ROW_VISIBILITY));
        }
        Ok(scope)
    }

    fn call<T>(&self, request: &Request<T>, database: String, request_bytes: usize) -> Result<NativeCall, Status> {
        let admitted = admission::Admitted::of(request)?;
        let egress = rtdb_grpc::router::require_egress(request.extensions())?.clone();
        let lane = rtdb_grpc::traffic_lane::parse(request.metadata()).map_err(|why| status::incorrect(why))?;
        NativeCall::new(lane, admitted, egress, database, request_bytes, self.node())
    }

    async fn query(&self, request: Request<proto::QueryRequest>) -> Result<Response<Output<proto::QueryFrame>>, Status> {
        let body = request.get_ref();
        let call = self.call(&request, body.database.clone(), body.encoded_len())?;
        let body = request.into_inner();
        self.v1_query(call, body).await
    }

    async fn changes(&self, request: Request<proto::ChangesRequest>) -> Result<Response<Output<proto::ChangesFrame>>, Status> {
        let body = request.get_ref();
        let call = self.call(&request, body.database.clone(), body.encoded_len())?;
        let body = request.into_inner();
        self.v1_changes(call, body).await
    }

    async fn transact(&self, request: Request<proto::TransactRequest>) -> Result<Response<proto::Receipt>, Status> {
        let body = request.get_ref();
        let call = self.call(&request, body.database.clone(), body.encoded_len())
            .map_err(|refused| status::write_end(unasked_status(refused)))?;
        let body = request.into_inner();
        // A cancelled write may already be with the writer, so its key stays unsettled.
        let cancelled = || WriteEnd::behind(Anomaly::from_code(rtdb_database::errors::REQUEST_CANCELLED, "The rtdb.v1 write was cancelled"));
        call.cancellation.run_until_cancelled(self.v1_transact(&call, body)).await
            .unwrap_or_else(|| Err(cancelled()))
            .map(Response::new).map_err(status::write_end)
    }

    async fn tx_status(&self, request: Request<proto::TxStatusRequest>) -> Result<Response<proto::Receipt>, Status> {
        let body = request.get_ref();
        let call = self.call(&request, body.database.clone(), body.encoded_len())
            .map_err(|refused| status::write_end(unasked_status(refused)))?;
        let body = request.into_inner();
        let cancelled = || unasked(Anomaly::from_code(rtdb_database::errors::REQUEST_CANCELLED, "The rtdb.v1 call was cancelled"));
        call.cancellation.run_until_cancelled(self.v1_tx_status(&call, body)).await
            .unwrap_or_else(|| Err(cancelled()))
            .map(Response::new).map_err(status::write_end)
    }

    async fn capabilities(&self, request: Request<proto::CapabilitiesRequest>) -> Result<Response<Capabilities>, Status> {
        let admitted = admission::Admitted::of(&request)?;
        let caller = rtdb_grpc::caller::effective_capabilities(admitted.principal()).map_err(rtdb_wire::grpc::anomaly)?;
        Ok(Response::new(native_capabilities(caller)))
    }
}

pub(crate) fn placement_changed() -> Status {
    Status::unavailable("This node no longer holds the native session's deployment")
}

/// The reply frame carrying one Arrow IPC message of a query answer.
pub(crate) fn query_ipc(frame: FlightData, memory: &Arc<MemoryBudget>) -> Result<proto::QueryFrame, Status> {
    Ok(proto::QueryFrame { frame: Some(proto::query_frame::Frame::ArrowIpc(frames::encapsulate(frame, memory)?)) })
}

/// The reply frame carrying one Arrow IPC message of a change page.
pub(crate) fn changes_ipc(frame: FlightData, memory: &Arc<MemoryBudget>) -> Result<proto::ChangesFrame, Status> {
    Ok(proto::ChangesFrame { frame: Some(proto::changes_frame::Frame::ArrowIpc(frames::encapsulate(frame, memory)?)) })
}

impl NamedService for NativeService {
    const NAME: &'static str = native_paths::SERVICE;
}

impl AdmittedRoutes for NativeService {
    fn route(path: &str) -> Option<Route> {
        session_service_step::is_served(called(path)).then_some(Route::Ordinary)
    }

    fn refusal(path: &str, status: Status) -> Status {
        if names_a_key(path) { status::write_end(unasked_status(status)) } else { status::map_status(status) }
    }

    /// A write may be with the writer when its call is stopped, so its key stays unsettled, and so does one that was asked for.
    fn write_state(path: &str) -> WriteState {
        if names_a_key(path) { WriteState::MaybeHeld } else { WriteState::Reads }
    }

    /// A change feed and the lookup of a receipt run no statement.
    fn statement_time(&self, path: &str) -> Option<Duration> {
        session_service_step::runs_statement(called(path)).then(|| self.node().default_statement_timeout()).flatten()
    }
}

/// Whether `request` erases anything, and the right that all of it asks for.
fn asked_right(request: &proto::TransactRequest) -> (bool, Right) {
    let operations = || request.ops.iter().chain(&request.otherwise);
    let erases = |op: &proto::Op| matches!(&op.op, Some(proto::op::Op::Erase(_)));
    let uses_erasure = operations().any(erases);
    let right = match session_service_step::right_asked(operations().next().is_none(), uses_erasure, operations().all(erases)) {
        Asked::Erase => Right::Erase,
        Asked::Read => Right::Read,
        Asked::Write => Right::Write,
    };
    (uses_erasure, right)
}

/// The method that `path` names.
fn called(path: &str) -> Called {
    match path {
        native_paths::CAPABILITIES => Called::Capabilities,
        native_paths::QUERY => Called::Query,
        native_paths::TRANSACT => Called::Transact,
        native_paths::TX_STATUS => Called::TxStatus,
        native_paths::CHANGES => Called::Changes,
        _ => Called::Unknown,
    }
}

/// Whether a call of `path` writes under a retry key, or asks for one.
fn names_a_key(path: &str) -> bool { matches!(path, native_paths::TRANSACT | native_paths::TX_STATUS) }

/// `refused` before anybody looked up the key of the call, so it says nothing of an earlier call under it.
fn unasked(refused: Anomaly) -> WriteEnd { WriteEnd::before(refused, Key::Uncompared) }

/// [`unasked`] of a refusal that is a status already.
fn unasked_status(refused: Status) -> WriteEnd { status::refused_write(refused, Key::Uncompared) }

/// The answer to a path this service does not serve.
pub(crate) fn unimplemented() -> http::Response<Body> {
    rtdb_wire::grpc::anomaly(Anomaly::from_code(
        crate::errors::UNIMPLEMENTED,
        "Unknown rtdb.v1.Rtdb method",
    ))
    .into_http()
}

macro_rules! unary {
    ($service:expr, $request:expr, $handler:ident, $req:ty, $reply:ty, $codec:expr) => {{
        struct Method(NativeService);
        impl UnaryService<$req> for Method {
            type Response = $reply;
            type Future = BoxFuture<Result<Response<$reply>, Status>>;
            fn call(&mut self, request: Request<$req>) -> Self::Future {
                let service = self.0.clone();
                Box::pin(async move { service.$handler(request).await })
            }
        }
        let service = $service;
        let codec = $codec;
        let request = $request;
        Box::pin(async move {
            let mut grpc = Grpc::new(codec)
                .max_decoding_message_size(rtdb_wire::limits::MAX_MESSAGE_BYTES)
                .max_encoding_message_size(rtdb_wire::limits::MAX_MESSAGE_BYTES);
            Ok(grpc.unary(Method(service), request).await)
        })
    }};
}

macro_rules! server_streaming {
    ($service:expr, $request:expr, $handler:ident, $req:ty, $reply:ty, $codec:expr) => {{
        struct Method(NativeService);
        impl ServerStreamingService<$req> for Method {
            type Response = $reply;
            type ResponseStream = Output<$reply>;
            type Future = BoxFuture<Result<Response<Self::ResponseStream>, Status>>;
            fn call(&mut self, request: Request<$req>) -> Self::Future {
                let service = self.0.clone();
                Box::pin(async move { service.$handler(request).await })
            }
        }
        let service = $service;
        let codec = $codec;
        let request = $request;
        Box::pin(async move {
            let mut grpc = Grpc::new(codec)
                .max_decoding_message_size(rtdb_wire::limits::MAX_MESSAGE_BYTES)
                .max_encoding_message_size(rtdb_wire::limits::MAX_MESSAGE_BYTES);
            Ok(grpc.server_streaming(Method(service), request).await)
        })
    }};
}

impl Service<http::Request<Body>> for NativeService {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        if let Err(status) = rtdb_grpc::router::require_egress(request.extensions()) {
            return Box::pin(async move { Ok(status.into_http()) });
        }
        let service = self.clone();
        match request.uri().path() {
            native_paths::QUERY => server_streaming!(service, request, query, proto::QueryRequest, proto::QueryFrame, RequestCodec::of(&request)),
            native_paths::CHANGES => server_streaming!(service, request, changes, proto::ChangesRequest, proto::ChangesFrame, RequestCodec::of(&request)),
            native_paths::TRANSACT => unary!(service, request, transact, proto::TransactRequest, proto::Receipt, RequestCodec::of(&request)),
            native_paths::TX_STATUS => unary!(service, request, tx_status, proto::TxStatusRequest, proto::Receipt, RequestCodec::of(&request)),
            native_paths::CAPABILITIES => unary!(service, request, capabilities, proto::CapabilitiesRequest, Capabilities, RequestCodec::of(&request)),
            _ => Box::pin(async move { Ok(unimplemented()) }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_native_rpc_admits_as_an_ordinary_call_and_no_other_path_is_routed() {
        for path in [
            native_paths::CAPABILITIES, native_paths::QUERY, native_paths::TRANSACT, native_paths::TX_STATUS,
            native_paths::CHANGES,
        ] {
            assert_eq!(NativeService::route(path), Some(Route::Ordinary), "{path}");
        }
        assert_eq!(NativeService::route("/rtdb.v1.Rtdb/OpenExactRead"), None);
        assert_eq!(NativeService::route("/rtdb.data.v1.Data/Read"), None);
    }

    #[test]
    fn an_unknown_native_method_is_unimplemented_with_a_typed_error() {
        let response = unimplemented();
        let code = response.headers().get("grpc-status").expect("grpc-status");
        assert_eq!(code, (tonic::Code::Unimplemented as i32).to_string().as_str());
        assert!(response.headers().contains_key("rtdb-error-bin"));
    }

    #[test]
    fn capabilities_advertise_the_limits_the_service_enforces() {
        let limits = native_capabilities(Default::default()).limits.expect("limits");
        assert_eq!(limits.max_page_rows, rtdb_value::MAX_ANSWER_ROWS);
        assert_eq!(limits.max_change_groups, MAX_CHANGE_GROUPS);
        assert_eq!(limits.max_wait_millis, MAX_WAIT.as_millis() as u64);
    }
}
