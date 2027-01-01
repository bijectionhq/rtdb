//! The passive tonic gRPC service `rtdb.v1.Rtdb` (Pass N §3.3): native SQL reads, transactions, receipt reads and the
//! change feed, through the session, served on the pool's one HTTP/2 listener behind the shared admission
//! ([`rtdb_grpc::admission`]).
//!
//! Each RPC reads its admitted caller from the request extensions, binds the call to the database its typed `database`
//! field names, and admits it through [`ServiceAdmission`] on this node's catalog. A query naming a
//! database this node does not write is read on an enrolled exact replica ([`ExactReplicaResolver`]). Every answer frame
//! is handed to the connection's answer egress under its delivery grant.

use rtdb_grpc::flight::arrow::{self as wire, frames};
use rtdb_grpc::status;
use std::{
    collections::VecDeque,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use arrow_flight::FlightData;
use bytes::Bytes;
use futures::Stream;
use prost::Message;
use rtdb_auth::{Principal, Right};
use rtdb_trust::principal::{ROW_VISIBILITY, require_unrestricted_read};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_grpc::admission;
use rtdb_grpc::origin::DELEGATION_HEADER;
use rtdb_session::caller::{Caller, CallerOwner};
use rtdb_session::host::SessionHost;
use rtdb_session::key_births::{require_home, settle_origin};
use rtdb_database::transaction::native_receipt;
use rtdb_session::node_runtime::{Database, Node};
use rtdb_session::{Admitted, NativeWrite, PreparedSql, ReplicaAdmission, ServiceAdmission, SharedPlans, StatementOptions, StatementAdmission};
use {rtdb_value::{ending::WriteState, error::{Anomaly, Code, Key, Result as ValueResult, WriteEnd}}, rtdb_storage_encoding::logical::LogicalType};
use rtdb_adapter_api::v1::Capabilities;
use tokio_util::sync::CancellationToken;
use tonic::{
    Request, Response, Status,
    metadata::MetadataMap,
};
use rtdb_adapter_api::rpc::Answer;
use uuid::Uuid;


use crate::{
    grpc::{
        advertise_streams,
        replica::{ExactReplicaAttachment, ExactReplicaResolver},
    },
    transact::{self, decode_retry_key},
};

#[path = "session_service_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod session_service_step;
use session_service_step::Asked;

pub(crate) const MAX_CHANGE_GROUPS: u32 = 256;
pub(crate) const MAX_WAIT: Duration = Duration::from_secs(30);

/// Every `x-rtdb-*` header that a native `rtdb.v1` statement RPC may carry: traffic lane,
/// delegated gateway origin, capability requirements, and the client's database routing target.
const KNOWN_HEADERS: [&str; 4] = [
    rtdb_wire::grpc::TRAFFIC_LANE_HEADER,
    DELEGATION_HEADER,
    rtdb_wire::requirement::REQUIRE_HEADER,
    rtdb_wire::grpc::database::DATABASE_TARGET_HEADER,
];

/// Refuses any `x-rtdb-*` header that has no effect on a native `rtdb.v1` statement RPC.
pub(crate) fn refuse_unknown_headers(metadata: &MetadataMap) -> Result<(), Status> {
    rtdb_wire::grpc::refuse_unknown_rtdb_headers(metadata, &KNOWN_HEADERS)
        .map_err(|name| status::incorrect(&format!("rtdb.v1 has no header {name}")))
}

/// How many prepared statements the service keeps.
const PLANS_KEPT: usize = 32;

pub type Output<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;


/// One admitted `rtdb.v1` call: its caller, the database its request names, and the memory, cancellation and answer
/// egress it runs under.
pub struct NativeCall {
    pub(crate) lane: rtdb_budget::traffic_lane::TrafficLane,
    pub caller: Arc<Caller<Principal>>,
    pub database: String,
    pub cancellation: CancellationToken,
    admitted: admission::Admitted,
    reservation: Arc<MemoryReservation>,
}

impl NativeCall {
    /// The call `admitted` makes on `database`, charging its `request_bytes` request to the call's memory scope.
    fn new(lane: rtdb_budget::traffic_lane::TrafficLane, admitted: admission::Admitted, database: String, request_bytes: usize, node: &Node) -> Result<Self, Status> {
        if database.is_empty() {
            return Err(status::incorrect("An rtdb.v1 request names its database"));
        }
        let reservation = admitted.memory()
            .reserve(session_service_step::request_charge(request_bytes))
            .map_err(rtdb_wire::grpc::anomaly)?;
        let caller = Arc::new(Caller {
            owner: CallerOwner::from_entropy(node.entropy().as_ref()).map_err(rtdb_wire::grpc::anomaly)?,
            principal: Arc::clone(admitted.principal()),
            mac: None,
        });
        Ok(Self {
            lane,
            caller,
            database,
            cancellation: admitted.cancellation().clone(),
            admitted,
            reservation,
        })
    }

    /// Only this query's work expires. The admitted transport stays live to deliver its refusal.
    pub(super) fn begin_statement(&mut self, node: &Node) -> rtdb_session::StatementTime {
        self.cancellation = self.admitted.cancellation().child_token();
        node.begin_stateless_statement(self.cancellation.clone())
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

    /// Routed reads require a witness from the database that served them.
    pub async fn delivery_headers(
        &self, database: Option<&rtdb_database::serving::HostedDatabase>,
    ) -> Result<MetadataMap, Status> {
        let mut headers = MetadataMap::new();
        if self.admitted.routed_delivery() {
            let database = database.ok_or_else(|| Status::unavailable("The answer has no keeper witness to route"))?;
            let witness = database.relay_witness().await.map_err(rtdb_wire::grpc::anomaly)?;
            let wire = rtdb_database::delivery::relay_witness_header(&witness)
                .parse().map_err(|_| Status::internal("Invalid relay witness"))?;
            headers.insert(DELEGATION_HEADER, wire);
        }
        Ok(headers)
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
    fn reuse(&self, scope: Uuid, sql: &str, types: &[LogicalType], plans: Option<&Arc<SharedPlans>>) -> Option<PreparedSql> {
        let mut cached = self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let index = cached.iter().position(|(name, plan)| {
            session_service_step::plan_answers(*name == scope, plan.source() == sql, plan.parameter_types() == types)
        })?;
        let entry = cached.remove(index)?;
        let plan = entry.1.clone().with_plan_cache(plans);
        cached.push_back(entry);
        Some(plan)
    }

    pub(crate) fn prepare(
        &self,
        scope: Uuid,
        sql: &str,
        context: &StatementAdmission,
        types: &[LogicalType],
        plans: Option<&Arc<SharedPlans>>,
    ) -> ValueResult<PreparedSql> {
        if let Some(plan) = self.reuse(scope, sql, types, plans) {
            return Ok(plan);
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

    fn write_attachment(
        &self, call: &NativeCall, request: &rtdb_adapter_api::v1::TransactRequest,
    ) -> Result<(Arc<Database>, Right), WriteEnd> {
        let (uses_erasure, right) = asked_right(request);
        if uses_erasure {
            call.caller.principal.require_erasure(&call.database).map_err(unasked)?;
        }
        let database = self.wire_attachment(call, right).map_err(unasked_status)?;
        Ok((database, right))
    }

    pub async fn v1_transact(&self, call: &NativeCall, request: rtdb_adapter_api::v1::TransactRequest) -> Result<rtdb_adapter_api::v1::Receipt, WriteEnd> {
        let issued = decode_retry_key(request.retry_identity.as_ref()).map_err(|status| status::refused_write(status, Key::Absent))?;
        let key = issued.native_ledger_key();
        let (database, right) = self.write_attachment(call, &request)?;
        let admitted = self.admit_attached(call, &database, right).map_err(unasked_status)?;
        let request = transact::request(
            request,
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
        mut request: rtdb_adapter_api::v1::TxStatusRequest,
    ) -> Result<rtdb_adapter_api::v1::Receipt, WriteEnd> {
        let issued = decode_retry_key(request.retry_identity.as_ref()).map_err(|status| status::refused_write(status, Key::Absent))?;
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
        let identity = session_service_step::replica_identity(target.id, replica.read.database_id(), target.birth_key.len());
        let scope_matches = session_service_step::replica_scope(
            target.pool.as_str(), target.birth_key.as_slice(), replica.read.capability_scope(),
        );
        if !session_service_step::enrollment_matches(identity, scope_matches)
            || self.node().catalog().database(&call.database).is_ok()
        {
            return Err(status::map_status(placement_changed()));
        }
        Ok(scope)
    }

    fn call<T>(&self, request: &Request<T>, database: String, request_bytes: usize) -> Result<NativeCall, Status> {
        let admitted = admission::Admitted::of(request)?;
        refuse_unknown_headers(request.metadata())?;
        let lane = rtdb_grpc::traffic_lane::parse(request.metadata()).map_err(|why| status::incorrect(why))?;
        NativeCall::new(lane, admitted, database, request_bytes, self.node())
    }

    async fn query(&self, request: Request<rtdb_adapter_api::v1::QueryRequest>) -> Result<Response<Output<rtdb_adapter_api::v1::QueryFrame>>, Status> {
        let body = request.get_ref();
        let call = self.call(&request, body.database.clone(), body.encoded_len())?;
        let body = request.into_inner();
        self.v1_query(call, body).await
    }

    async fn changes(&self, request: Request<rtdb_adapter_api::v1::ChangesScan>) -> Result<Response<Output<rtdb_adapter_api::v1::ChangesFrame>>, Status> {
        let body = request.get_ref();
        let call = self.call(&request, body.database.clone(), body.encoded_len())?;
        let body = request.into_inner();
        self.v1_changes(call, body).await
    }

    async fn transact(&self, request: Request<rtdb_adapter_api::v1::TransactRequest>) -> Result<Response<rtdb_adapter_api::v1::Receipt>, Status> {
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

    async fn tx_status(&self, request: Request<rtdb_adapter_api::v1::TxStatusRequest>) -> Result<Response<rtdb_adapter_api::v1::Receipt>, Status> {
        let body = request.get_ref();
        let call = self.call(&request, body.database.clone(), body.encoded_len())
            .map_err(|refused| status::write_end(unasked_status(refused)))?;
        let body = request.into_inner();
        let cancelled = || unasked(Anomaly::from_code(rtdb_database::errors::REQUEST_CANCELLED, "The rtdb.v1 call was cancelled"));
        call.cancellation.run_until_cancelled(self.v1_tx_status(&call, body)).await
            .unwrap_or_else(|| Err(cancelled()))
            .map(Response::new).map_err(status::write_end)
    }

}

pub(crate) fn placement_changed() -> Status {
    Status::unavailable("This node no longer holds the native session's deployment")
}

/// The reply frame carrying one Arrow IPC message of a query answer.
pub(crate) fn query_ipc(database_id: bytes::Bytes, frame: FlightData, memory: &Arc<MemoryBudget>) -> Result<rtdb_adapter_api::v1::QueryFrame, Status> {
    Ok(rtdb_adapter_api::v1::QueryFrame { database_id, outcome: Some(rtdb_adapter_api::v1::query_frame::Outcome::ArrowIpc(frames::encapsulate(frame, memory)?)) })
}

/// The reply frame carrying one Arrow IPC message of a change page.
pub(crate) fn changes_ipc(database_id: bytes::Bytes, frame: FlightData, memory: &Arc<MemoryBudget>) -> Result<rtdb_adapter_api::v1::ChangesFrame, Status> {
    Ok(rtdb_adapter_api::v1::ChangesFrame { database_id, outcome: Some(rtdb_adapter_api::v1::changes_frame::Outcome::ArrowIpc(frames::encapsulate(frame, memory)?)) })
}

impl rtdb_adapter_api::rpc::Statements for NativeService {
    fn query(&self, request: Request<rtdb_adapter_api::v1::QueryRequest>) -> Answer<'_, Output<rtdb_adapter_api::v1::QueryFrame>> {
        Box::pin(self.query(request))
    }

    fn changes(&self, request: Request<rtdb_adapter_api::v1::ChangesScan>) -> Answer<'_, Output<rtdb_adapter_api::v1::ChangesFrame>> {
        Box::pin(self.changes(request))
    }

    fn transact(&self, request: Request<rtdb_adapter_api::v1::TransactRequest>) -> Answer<'_, rtdb_adapter_api::v1::Receipt> {
        Box::pin(self.transact(request))
    }

    fn tx_status(&self, request: Request<rtdb_adapter_api::v1::TxStatusRequest>) -> Answer<'_, rtdb_adapter_api::v1::Receipt> {
        Box::pin(self.tx_status(request))
    }

    fn advertise(&self, offered: &mut Capabilities) {
        advertise_streams(offered)
    }
}

/// Whether `request` erases anything, and the right that all of it asks for.
fn asked_right(request: &rtdb_adapter_api::v1::TransactRequest) -> (bool, Right) {
    let operations = || request.mutations.iter().chain(&request.otherwise);
    let erases = |op: &rtdb_adapter_api::v1::tables::Mutation| matches!(&op.op, Some(rtdb_adapter_api::v1::tables::mutation::Op::EraseRows(_)));
    let (uses_erasure, asked) = session_service_step::transaction_access(
        operations().next().is_none(), operations().any(erases), operations().all(erases),
    );
    (uses_erasure, requested_right(asked))
}

fn requested_right(asked: Asked) -> Right {
    match asked {
        Asked::Erase => Right::Erase,
        Asked::Read => Right::Read,
        Asked::Write => Right::Write,
    }
}

/// `refused` before anybody looked up the key of the call, so it says nothing of an earlier call under it.
fn unasked(refused: Anomaly) -> WriteEnd { WriteEnd::before(refused, Key::Uncompared) }

/// [`unasked`] of a refusal that is a status already.
fn unasked_status(refused: Status) -> WriteEnd { status::refused_write(refused, Key::Uncompared) }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_replica_must_serve_the_enrolled_database_pool_and_birth() {
        use session_service_step::{replica_identity, replica_scope};

        let id = [1; 16];
        assert!(replica_identity(id, id, 2));
        assert!(!replica_identity(id, [2; 16], 2));
        assert!(!replica_identity(id, id, 0));
        assert!(replica_scope("east", b"ab", Some(("east", b"ab"))));
        assert!(!replica_scope("east", b"ab", None));
        assert!(!replica_scope("east", b"ab", Some(("west", b"ab"))));
        assert!(!replica_scope("east", b"ab", Some(("east", b"ac"))));
        assert!(!replica_scope("east", b"ab", Some(("east", b"a"))));
    }

    #[test]
    fn capabilities_advertise_the_limits_the_service_enforces() {
        let mut offered = Capabilities { features: vec!["typed.scope-keys".into()], ..Default::default() };
        advertise_streams(&mut offered);
        assert_eq!(offered.features, ["typed.scope-keys"]);
        let limits = offered.limits.expect("limits");
        assert_eq!(limits.max_page_rows, rtdb_storage_encoding::MAX_ANSWER_ROWS);
        assert_eq!(limits.max_change_groups, MAX_CHANGE_GROUPS);
        assert_eq!(limits.max_wait_millis, MAX_WAIT.as_millis() as u64);
    }

    #[test]
    fn native_headers_admit_only_known_rtdb_metadata() {
        let mut allowed = MetadataMap::new();
        allowed.insert("authorization", "Basic cnRkYjo=".parse().unwrap());
        allowed.insert(rtdb_wire::grpc::TRAFFIC_LANE_HEADER, "bulk".parse().unwrap());
        allowed.insert(DELEGATION_HEADER, "forward".parse().unwrap());
        allowed.insert(rtdb_wire::requirement::REQUIRE_HEADER, "typed.scope-keys".parse().unwrap());
        allowed.insert_bin(
            rtdb_wire::grpc::database::DATABASE_TARGET_HEADER,
            tonic::metadata::MetadataValue::from_bytes(b"target"),
        );
        refuse_unknown_headers(&allowed).unwrap();

        for unknown in [
            "x-rtdb-cut",
            "x-rtdb-valid-at",
            "x-rtdb-traffic_lane",
            "x-rtdb-changes-images",
            rtdb_wire::grpc::DATABASE_HEADER,
        ] {
            let mut headers = MetadataMap::new();
            headers.insert(unknown, "value".parse().unwrap());
            let err = refuse_unknown_headers(&headers).unwrap_err();
            assert_eq!(err.code(), tonic::Code::InvalidArgument, "{unknown}");
            assert!(err.message().contains(unknown), "{}", err.message());
        }

        let mut binary_unknown = MetadataMap::new();
        binary_unknown.insert_bin(
            rtdb_grpc::origin::ROUTED_CLIENT_HEADER,
            tonic::metadata::MetadataValue::from_bytes(b"forged"),
        );
        let err = refuse_unknown_headers(&binary_unknown).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(err.message().contains(rtdb_grpc::origin::ROUTED_CLIENT_HEADER));
    }
}
