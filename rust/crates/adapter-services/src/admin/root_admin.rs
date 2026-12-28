//! Operator-only mutual TLS transport. The peer listener never receives these connections.
use std::{io, pin::Pin, sync::Arc, task::{Context, Poll}, time::Duration};

use futures::StreamExt;
use bijection_effects::{WallClock, WallTime};
use rtdb_identity::{CertifiedOperator, OperatorAdmission, OperatorIdentity};
use rtdb_net::{NetStream, Network, listen::Listening};
use rtdb_trust::operator::OperatorActor;
use rtdb_wire::whole_stream::WholeAnswers;
use rtdb_adapter_api::{operator::v1 as proto, OperatorClient};
use rtdb_cell::control::ControlPlane;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_util::sync::CancellationToken;
use tonic::{Response, Status, transport::{Server, server::Connected}};

use super::{cell_operator::CellOperatorService, operator::OperatorService, region_admin::RegionAdminService};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod operator_step;

#[derive(Clone)]
pub(super) struct OperatorPeer {
    pub actor: OperatorActor,
    pub ip: Option<std::net::IpAddr>,
}

pub(super) struct Connection<T>(pub NetStream, pub T);

impl<T: Clone + Send + Sync + 'static> Connected for Connection<T> {
    type ConnectInfo = T;
    fn connect_info(&self) -> T { self.1.clone() }
}

impl<T: Unpin> AsyncRead for Connection<T> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl<T: Unpin> AsyncWrite for Connection<T> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

pub struct OperatorDialer {
    network: Arc<dyn Network>,
    identity: OperatorIdentity,
    wall: Arc<dyn WallClock>,
    within: Duration,
}

impl OperatorDialer {
    pub fn new(network: Arc<dyn Network>, identity: OperatorIdentity, within: Duration, wall: Arc<dyn WallClock>) -> Self {
        Self { network, identity, within, wall }
    }

    async fn connect(&self, control: &str) -> rtdb_value::error::Result<NetStream> {
        self.identity.connect(self.network.as_ref(), self.wall.clone(), control, self.within).await
    }

    async fn client(&self, addr: &str) -> rtdb_value::error::Result<OperatorClient<tonic::transport::Channel>> {
        Ok(OperatorClient::new(connect_operator(self, addr).await?))
    }

    pub async fn execute_operator(&self, addr: &str, request: rtdb_cell::admin::Request) -> rtdb_value::error::Result<rtdb_cell::admin::Reply> {
        super::commands::send(&mut self.client(addr).await?, request).await.map_err(refusal)
    }

    pub async fn move_database(
        &self, addr: &str, pool: &str, node: &str, database: rtdb_storage_encoding::coord::DatabaseId, to: Option<String>,
    ) -> rtdb_value::error::Result<()> {
        self.client(addr).await?.move_database(proto::MoveRequest {
            target: Some(proto::NodeTarget { pool: pool.into(), node: node.into() }), database_id: database.0.to_vec(), to,
        }).await.map_err(refusal)?;
        Ok(())
    }

    pub async fn drain(&self, addr: &str, pool: &str, node: &str) -> rtdb_value::error::Result<()> {
        self.client(addr).await?.drain(proto::DrainRequest {
            target: Some(proto::NodeTarget { pool: pool.into(), node: node.into() }),
        }).await.map_err(refusal)?;
        Ok(())
    }

    /// Gives the Control at `addr` an order about a lost region ([`rtdb_adapter_api::RegionAdminClient`]).
    pub async fn failover_region(
        &self, addr: &str, request: rtdb_adapter_api::admin_v1::FailoverRegionRequest,
    ) -> rtdb_value::error::Result<rtdb_adapter_api::admin_v1::FailoverRegionReply> {
        let mut client = rtdb_adapter_api::RegionAdminClient::new(connect_operator(self, addr).await?);
        client.failover_region(request).await.map(Response::into_inner).map_err(refusal)
    }
}

fn transport_error(error: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(crate::protocol::errors::ROOT_ADMIN, error.to_string())
}

pub async fn connect_operator(
    dialer: &OperatorDialer, control: &str,
) -> rtdb_value::error::Result<tonic::transport::Channel> {
    channel(dialer.connect(control).await?).await
}

pub(super) async fn channel(stream: NetStream) -> rtdb_value::error::Result<tonic::transport::Channel> {
    rtdb_grpc::client::channel(tonic::transport::Endpoint::from_static("http://control.rtdb"), stream)
        .await
        .map_err(|error| rtdb_value::error::Anomaly::from_code(crate::protocol::errors::ROOT_ADMIN, error.to_string()))
}

fn refusal(status: Status) -> rtdb_value::error::Anomaly {
    let plain = rtdb_value::error::Anomaly::from_code(crate::protocol::errors::ROOT_ADMIN, status.message().to_owned());
    operator_step::worded(rtdb_wire::grpc::decode_status_anomaly(&status), plain)
}

use rtdb_cell::lifecycle::region_recovery::OperatorRecovery;

/// Serves the operators that `accept` lets in, until its shutdown.
pub async fn serve_operator(
    plane: Arc<ControlPlane>,
    recovery: OperatorRecovery,
    accept: Listening,
    admission: OperatorAdmission,
    cancellation: CancellationToken,
) -> rtdb_value::error::Result<()> {
    let (admitted, incoming) = tokio::sync::mpsc::channel(operator_step::queued_connections());
    let incoming = tokio_stream::wrappers::ReceiverStream::new(incoming).map(io::Result::Ok);
    let cell = CellOperatorService { plane, recovery };
    let serving = Server::builder()
        .http2_max_header_list_size(rtdb_auth::MAX_REQUEST_HEADER_LIST_BYTES)
        .max_concurrent_streams(operator_step::connection_streams())
        .concurrency_limit_per_connection(operator_step::connection_calls())
        .add_service(WholeAnswers::of(RegionAdminService(cell.clone())))
        .add_service(WholeAnswers::of(OperatorService { cell }))
        .serve_with_incoming_shutdown(incoming, cancellation.cancelled_owned());
    tokio::try_join!(admit(accept, admission, admitted), async { serving.await.map_err(transport_error) })?;
    Ok(())
}

/// The actor that the verified certificate of an operator names.
fn operator_actor(operator: &CertifiedOperator) -> OperatorActor {
    OperatorActor::from_handshake(
        operator.subject().cell().clone(), operator.subject().name().to_owned(), operator.key(),
        WallTime::from_system_time(operator.not_after()),
    )
}

/// Hands the server each connection that an operator's certificate opened. One that fails ends alone.
async fn admit(
    accept: Listening, admission: OperatorAdmission, admitted: tokio::sync::mpsc::Sender<Connection<OperatorPeer>>,
) -> rtdb_value::error::Result<()> {
    let admission = Arc::new(admission);
    accept.run(move |stream| {
        let (admission, admitted) = (admission.clone(), admitted.clone());
        async move {
            let ip = stream.peer_addr().as_tcp().map(|addr| addr.ip());
            match admission.accept(stream, Duration::from_secs(10)).await {
                Ok((stream, certified)) => {
                    let peer = OperatorPeer { actor: operator_actor(&certified), ip };
                    let _ = admitted.send(Connection(stream, peer)).await;
                }
                Err(error) => tracing::debug!(%error, "Operator handshake refused"),
            }
        }
    }, |_| async {}).await
}
