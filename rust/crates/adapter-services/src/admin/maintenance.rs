//! Only a registered Control process dispatches maintenance to a node.
//! The operator connection ends at Control and never reaches this protocol.
use std::sync::Arc;
use rtdb_wire::whole_stream::WholeAnswers;
use rtdb_adapter_api::{evidence::retired_wire::CheckedReplyCodec, maintenance::v1 as proto, status::invalid_request_status};
use rtdb_cell::{agent::Agent, control::ControlPlane, peer::{self, ExtensionProtocol, MAINTENANCE_ALPN}};
use rtdb_identity::network_caps::CellChannel;
use rtdb_identity_records::{Certified, PoolAddress};
use rtdb_trust::operator::Permit;
use rtdb_storage_encoding::coord::DatabaseId;
use tonic::{Request, Response, Status, body::Body, metadata::{Ascii, MetadataValue}, server::NamedService};
use crate::protocol::{decode::data::checked_codec, requirement::require_known_features, status::{WriteStatus, forbidden_status, unsupported_status}};
use super::root_admin::{Connection, channel};

#[path = "maintenance_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod maintenance_step;
pub(super) use maintenance_step::named_database;
use maintenance_step::Transfer;

const APPLY: &str = "/rtdb.maintenance.v1.Maintenance/Apply";

#[async_trait::async_trait]
pub trait NodeMaintenance: Send + Sync {
    fn request_drain(&self) -> rtdb_value::error::Result<()>;
    async fn flush(&self, database: &str, client_ip: Option<&str>, headers: http::HeaderMap) -> rtdb_value::error::Result<bool>;
}

#[derive(Clone)]
pub struct Maintenance {
    pub agent: Arc<Agent>,
    pub host: Arc<dyn NodeMaintenance>,
}

#[async_trait::async_trait]
impl ExtensionProtocol for Maintenance {
    fn alpn(&self) -> &'static str { MAINTENANCE_ALPN }

    async fn serve(&self, own: &PoolAddress, channel: CellChannel, _: &dyn bijection_effects::Monotonic) -> rtdb_value::error::Result<()> {
        let control = channel.peer().clone();
        if !own.is_data() || !self.agent.admits_control(&control).await? { return Err(peer::unauthenticated()); }
        let stream = Connection(channel.into_stream(), control);
        tonic::transport::Server::builder().max_concurrent_streams(1).add_service(WholeAnswers::of(self.clone()))
            .serve_with_incoming(tokio_stream::once(Ok::<_, std::io::Error>(stream))).await
            .map_err(|error| rtdb_value::error::Anomaly::from_code(rtdb_cell_registers::errors::ACT_OUTCOME, error.to_string()))
    }
}

impl NamedService for Maintenance {
    const NAME: &'static str = "rtdb.maintenance.v1.Maintenance";
}

rtdb_adapter_server::http_service!(Maintenance);

impl Maintenance {
    fn dispatch(&self, request: http::Request<Body>) -> rtdb_adapter_server::dispatch::HttpReply {
        if let Err(status) = require_known_features(request.headers()) {
            return Box::pin(async move { Ok(status.into_http()) });
        }
        if request.uri().path() != APPLY {
            return Box::pin(async { Ok(unsupported_status("maintenance.method", "Unknown maintenance method").into_http()) });
        }
        rtdb_adapter_server::unary_route!(self.clone(), request, apply, proto::Work, proto::Result, checked_codec(), Some(4096), Some(1024))
    }

    async fn apply(&self, request: Request<proto::Work>) -> Result<Response<proto::Result>, Status> {
        use proto::work::Action;
        let peer = request.extensions().get::<Certified>().ok_or_else(|| forbidden_status("Missing Control peer"))?;
        if !self.agent.admits_control(peer).await.map_err(rtdb_wire::grpc::anomaly)? {
            return Err(forbidden_status("Control registration expired"));
        }
        let (metadata, _, work) = request.into_parts();
        let flush = match work.action.ok_or_else(|| invalid_request_status("Missing work"))? {
            Action::Transfer(transfer) => {
                self.transfer(transfer).await?;
                None
            }
            Action::Quiesce(_) => {
                self.host.request_drain().map_err(rtdb_wire::grpc::anomaly)?;
                None
            }
            Action::Flush(flush) => Some(self.host.flush(&flush.database, flush.client_ip.as_deref(), metadata.into_headers())
                .await.map_err(rtdb_wire::grpc::anomaly)?),
        };
        Ok(Response::new(proto::Result { flushed: maintenance_step::reports_flush(flush) }))
    }

    async fn transfer(&self, transfer: proto::Transfer) -> Result<(), Status> {
        let db = DatabaseId(maintenance_step::database_bytes(&transfer.database_id)
            .ok_or_else(|| invalid_request_status("Invalid database"))?);
        match maintenance_step::transfer(transfer.successor) {
            Transfer::To(node) => self.agent.mover().move_to(db, &node).await,
            Transfer::Parked => self.agent.residency().park(db).await,
        }.map_err(rtdb_wire::grpc::anomaly)
    }
}

pub(super) async fn dispatch(
    plane: &ControlPlane, permit: &Permit, action: proto::work::Action, authorization: Option<MetadataValue<Ascii>>,
) -> Result<proto::Result, WriteStatus> {
    let refused = |error| WriteStatus::refused(rtdb_wire::grpc::anomaly(error));
    let stream = plane.maintenance_channel(permit).await.map_err(refused)?;
    let mut client = tonic::client::Grpc::new(WholeAnswers::of(channel(stream.into_stream()).await.map_err(refused)?));
    client.ready().await.map_err(|_| WriteStatus::refused(rtdb_grpc::status::unavailable("Maintenance channel unavailable")))?;
    let mut request = Request::new(proto::Work { action: Some(action) });
    if let Some(value) = authorization { request.metadata_mut().insert("authorization", value); }
    plane.advance_operator(permit).await.map_err(refused)?;
    client.unary(request, http::uri::PathAndQuery::from_static(APPLY), CheckedReplyCodec::default()).await
        .map(Response::into_inner).map_err(WriteStatus::of_node)
}
