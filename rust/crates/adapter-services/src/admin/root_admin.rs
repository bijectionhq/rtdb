//! Operator-only mutual TLS transport. The peer listener never receives these connections.
use std::{io, pin::Pin, sync::Arc, task::{Context, Poll}, time::Duration};

use futures::StreamExt;
use bijection_effects::WallTime;
use rtdb_identity::{CertifiedOperator, OperatorAdmission};
use rtdb_net::{NetStream, listen::Listening};
use rtdb_trust::operator::OperatorActor;
use rtdb_wire::whole_stream::WholeAnswers;
pub use rtdb_operator_client::{OperatorDialer, connect_operator};
use rtdb_cell::control::ControlPlane;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_util::sync::CancellationToken;
use tonic::transport::{Server, server::Connected};

use super::{cell_operator::CellOperatorService, operator::OperatorService, region_admin::RegionAdminService};

use rtdb_operator_client::connection_step as operator_step;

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
    tokio::try_join!(admit(accept, admission, admitted), async { serving.await.map_err(rtdb_operator_client::transport_error) })?;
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
                Err(error) => tracing::debug!(code = error.code.name, "Operator handshake refused"),
            }
        }
    }, |_| async {}).await
}
