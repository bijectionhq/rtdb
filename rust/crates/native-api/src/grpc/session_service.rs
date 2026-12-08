//! Session-backed `rtdb.v1` native service (`Transact`, `TxStatus`, `Query`, `Changes`).
//!
//! Replaces the legacy `flight-sql/src/v1*` module tree with a concrete session-driven
//! native service in `rtdb-native-api::grpc`.

use std::{collections::VecDeque, pin::Pin, sync::{Arc, Mutex}, time::Duration};

use arrow_flight::FlightData;
use bytes::Bytes;
use futures::Stream;
use prost::Message;
use rtdb_auth::Right;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_cell::database_handle::delivery::{DeliveryCutoff, DeliveryGrant};
use rtdb_session::connection::Caller;
use rtdb_session::host::SessionHost;
use rtdb_session::node_runtime::Database;
use rtdb_session::{Admitted, AdmittedStatus, NativeWrite, PreparedSql, SharedPlans, StatementOptions, StatementRead};
use rtdb_value::{error::{Anomaly, Result as ValueResult}, logical::LogicalType};
use tokio_util::sync::CancellationToken;
use tonic::Status;
use uuid::Uuid;

use crate::{
    action::decode_action_body,
    error,
    flight::wire,
    grpc::replica::{ExactReplicaAttachment, ExactReplicaResolver},
    transact::{self, check_key, require_main_source},
    v1 as proto,
};

pub(crate) const MAX_PAGE_ROWS: u32 = 4096;
pub(crate) const MAX_CHANGE_GROUPS: u32 = 256;
pub(crate) const MAX_WAIT: Duration = Duration::from_secs(30);

pub type Output<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

/// Delivery fence callback provided by the transport layer for streaming native replies.
pub trait NativeDelivery: Send + Sync {
    fn delivery_headers(
        &self,
        grant: &DeliveryGrant,
        streaming: bool,
    ) -> Result<(tonic::metadata::MetadataMap, Option<DeliveryCutoff>), Status>;

    fn handoff(&self, grant: DeliveryGrant, cutoff: Option<DeliveryCutoff>) -> Result<(), Status>;
}

/// Per-call context for an admitted `rtdb.v1` native RPC.
pub struct NativeCall {
    pub caller: Arc<Caller<rtdb_auth::Principal>>,
    pub database: String,
    pub memory: Arc<MemoryBudget>,
    pub reservation: Arc<MemoryReservation>,
    pub cancellation: CancellationToken,
    pub exact_replica: Option<(String, Uuid, Uuid)>,
    pub exact_read_only: bool,
    pub fresh_replica: bool,
    pub delivery: Option<Arc<dyn NativeDelivery>>,
}

impl NativeCall {
    pub fn memory(&self) -> &Arc<MemoryBudget> {
        &self.memory
    }

    pub fn request_reservation(&self) -> Arc<MemoryReservation> {
        Arc::clone(&self.reservation)
    }

    pub fn retain_request_bytes(&self, bytes: impl Into<Bytes>) -> Bytes {
        wire::retain(bytes, self.request_reservation())
    }

    pub fn delivery_headers(
        &self,
        grant: &DeliveryGrant,
        streaming: bool,
    ) -> Result<(tonic::metadata::MetadataMap, Option<DeliveryCutoff>), Status> {
        if let Some(delivery) = &self.delivery {
            return delivery.delivery_headers(grant, streaming);
        }
        Ok((tonic::metadata::MetadataMap::new(), None))
    }

    pub fn handoff(&self, grant: DeliveryGrant, cutoff: Option<DeliveryCutoff>) -> Result<(), Status> {
        if let Some(delivery) = &self.delivery {
            return delivery.handoff(grant, cutoff);
        }
        grant.check().map_err(crate::flight::error::status)?;
        if grant.is_bounded() || cutoff.is_some() {
            return Err(Status::unavailable("Native answer transport has no delivery fence"));
        }
        grant.observe_answer();
        Ok(())
    }

    pub fn error(&self, status: Status) -> Status {
        status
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
        context: &StatementRead,
        types: &[LogicalType],
        plans: Option<&Arc<SharedPlans>>,
    ) -> ValueResult<PreparedSql> {
        {
            let mut cached = self.0.lock().expect("plan cache lock");
            if let Some(index) = cached.iter().position(|(name, plan)| {
                *name == scope && plan.source() == sql && plan.parameter_types() == types
            }) {
                let entry = cached.remove(index).expect("matching prepared statement");
                let plan = entry.1.clone().with_plan_cache(plans);
                cached.push_back(entry);
                return Ok(plan);
            }
        }
        let prepared = prepare_read(sql, context, types, plans)?;
        let mut cached = self.0.lock().expect("plan cache lock");
        if cached.len() == 32 {
            cached.pop_front();
        }
        cached.push_back((scope, prepared.clone()));
        Ok(prepared)
    }
}

fn prepare_read(
    sql: &str,
    context: &StatementRead,
    types: &[LogicalType],
    plans: Option<&Arc<SharedPlans>>,
) -> ValueResult<PreparedSql> {
    let prepared = context.prepare(StatementOptions::with_parameter_types(types), sql, plans)?;
    if prepared.is_dml() || prepared.selects_read_settings() {
        return Err(Anomaly::incorrect(
            "rtdb/invalid-request",
            "Query requires read-only SQL and uses Source for its read settings",
        ));
    }
    Ok(prepared)
}

/// Concrete session-backed `rtdb.v1` service over [`SessionHost`].
#[derive(Clone)]
pub struct NativeSessionService {
    pub(crate) host: SessionHost,
    pub(crate) plans: Arc<ReadPlanCache>,
    pub(crate) page_token_ttl: Duration,
    pub(crate) exact_replicas: Option<Arc<dyn ExactReplicaResolver>>,
}

impl NativeSessionService {
    pub fn new(host: SessionHost, page_token_ttl: Duration) -> Self {
        Self {
            host,
            plans: Arc::new(ReadPlanCache::default()),
            page_token_ttl,
            exact_replicas: None,
        }
    }

    pub fn with_exact_replicas(mut self, resolver: Arc<dyn ExactReplicaResolver>) -> Self {
        self.exact_replicas = Some(resolver);
        self
    }

    pub async fn v1_transact(&self, call: &NativeCall, source: Bytes) -> Result<Vec<u8>, Status> {
        let request: proto::TransactRequest = decode_action_body(source)?;
        check_key(&request.key)?;
        let right = if request.ops.is_empty() && request.otherwise.is_empty() {
            Right::Read
        } else {
            Right::Write
        };
        let database = self.wire_attachment(call, right).await?;
        let admitted = self.admit_attached(call, &database, right)?;
        let request = transact::request(
            request,
            call.memory(),
            &|kind, table, name, columns, partition_columns, options| {
                database.validate_index_spec(kind, table, name, columns, partition_columns, options)
            },
        )?;
        let transaction = NativeWrite::from_request(request, call.request_reservation()).map_err(error::anomaly)?;
        let receipt = admitted.transact(transaction).await.map_err(error::anomaly)?;
        Ok(transact::receipt(receipt).encode_to_vec())
    }

    pub async fn v1_tx_status(
        &self,
        call: &NativeCall,
        mut request: proto::TxStatusRequest,
    ) -> Result<Vec<u8>, Status> {
        check_key(&request.key)?;
        let anchor = transact::status_anchor(&mut request, call.memory())?;
        let database = self.wire_attachment(call, Right::Write).await?;
        let admitted = self.admit_attached(call, &database, Right::Write)?;
        match admitted.tx_status(request.key, anchor).await.map_err(error::anomaly)? {
            AdmittedStatus::Unscoped(receipt) | AdmittedStatus::Labelled(receipt) => Ok(transact::receipt(receipt).encode_to_vec()),
        }
    }

    pub(crate) async fn wire_database(
        &self,
        call: &NativeCall,
        layer: proto::Layer,
        right: Right,
    ) -> Result<Arc<Database>, Status> {
        require_main_source(layer)?;
        let database = self.wire_attachment(call, right).await?;
        self.admit_attached(call, &database, right)?;
        Ok(database)
    }

    pub(crate) async fn wire_attachment(
        &self,
        call: &NativeCall,
        right: Right,
    ) -> Result<Arc<Database>, Status> {
        if call.fresh_replica {
            return Err(error::unsupported("rtdb.v1.route"));
        }
        call.caller.principal.authorize_right(&call.database, right).map_err(error::anomaly)?;
        let database = self.host.node().catalog().database(&call.database).map_err(error::anomaly)?;
        self.admit_attached(call, &database, right)?;
        Ok(database)
    }

    pub(crate) fn admit_attached<'a>(
        &'a self,
        call: &'a NativeCall,
        database: &'a Arc<Database>,
        right: Right,
    ) -> Result<Admitted<'a>, Status> {
        rtdb_session::admit(&call.caller, database, right, self.host.node(), &call.cancellation)
            .map_err(error::anomaly)
    }

    pub(crate) fn check_attachment(&self, call: &NativeCall, database: &Arc<Database>) -> Result<(), Status> {
        rtdb_session::check_attachment(&call.caller.principal, database, self.host.node(), &call.cancellation)
            .map_err(error::anomaly)
    }

    pub(crate) fn exact_replica(&self, call: &NativeCall) -> Result<ExactReplicaAttachment, Status> {
        let (name, installation, instance) = call
            .exact_replica
            .as_ref()
            .ok_or_else(|| error::unsupported("rtdb.v1.route"))?;
        self.exact_replicas
            .as_ref()
            .and_then(|resolver| resolver.resolve(name, *installation, *instance))
            .ok_or_else(|| error::map_status(placement_changed()))
    }
}

pub(crate) fn placement_changed() -> Status {
    Status::unavailable("This node no longer holds the native session's deployment")
}

pub(crate) fn trailer(message: impl Message) -> FlightData {
    FlightData {
        app_metadata: message.encode_to_vec().into(),
        ..Default::default()
    }
}
