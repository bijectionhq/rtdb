use std::{io, pin::Pin, sync::Arc, task::{Context, Poll}};

use arrow_flight::{self as flight, flight_service_server::{FlightService, FlightServiceServer}};
use futures::{StreamExt, stream::{self, BoxStream}};
use rtdb_cell::peer::Transport;
use rtdb_native_api::grant_roots::{self, GrantRootAdmin};
use tokio::{io::{AsyncRead, AsyncWrite, ReadBuf}, sync::mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, Streaming, transport::{Server, server::Connected}};

type Reply<T> = Result<Response<T>, Status>;
type Replies<T> = BoxStream<'static, Result<T, Status>>;

struct OperatorFlight(Arc<dyn GrantRootAdmin>);

#[tonic::async_trait]
impl FlightService for OperatorFlight {
    type DoActionStream = Replies<flight::Result>;
    type ListActionsStream = Replies<flight::ActionType>;

    async fn do_action(&self, request: Request<flight::Action>) -> Reply<Self::DoActionStream> {
        let action = request.into_inner();
        let body = grant_roots::dispatch(self.0.as_ref(), &action.r#type, action.body).await?;
        Ok(Response::new(stream::iter([Ok(flight::Result { body: body.into() })]).boxed()))
    }

    async fn list_actions(&self, _: Request<flight::Empty>) -> Reply<Self::ListActionsStream> {
        let actions = grant_roots::ACTIONS.into_iter().map(|name| Ok(flight::ActionType { r#type: name.into(), description: name.into() }));
        Ok(Response::new(stream::iter(actions).boxed()))
    }

    type HandshakeStream = Replies<flight::HandshakeResponse>;
    type ListFlightsStream = Replies<flight::FlightInfo>;
    type DoGetStream = Replies<flight::FlightData>;
    type DoPutStream = Replies<flight::PutResult>;
    type DoExchangeStream = Replies<flight::FlightData>;

    async fn handshake(&self, _: Request<Streaming<flight::HandshakeRequest>>) -> Reply<Self::HandshakeStream> { Err(unsupported()) }
    async fn list_flights(&self, _: Request<flight::Criteria>) -> Reply<Self::ListFlightsStream> { Err(unsupported()) }
    async fn get_flight_info(&self, _: Request<flight::FlightDescriptor>) -> Reply<flight::FlightInfo> { Err(unsupported()) }
    async fn poll_flight_info(&self, _: Request<flight::FlightDescriptor>) -> Reply<flight::PollInfo> { Err(unsupported()) }
    async fn get_schema(&self, _: Request<flight::FlightDescriptor>) -> Reply<flight::SchemaResult> { Err(unsupported()) }
    async fn do_get(&self, _: Request<flight::Ticket>) -> Reply<Self::DoGetStream> { Err(unsupported()) }
    async fn do_put(&self, _: Request<Streaming<flight::FlightData>>) -> Reply<Self::DoPutStream> { Err(unsupported()) }
    async fn do_exchange(&self, _: Request<Streaming<flight::FlightData>>) -> Reply<Self::DoExchangeStream> { Err(unsupported()) }
}

fn unsupported() -> Status { rtdb_native_api::error::unsupported("admin.grant-roots") }

struct OperatorConnection(Box<dyn Transport>);

impl Connected for OperatorConnection {
    type ConnectInfo = ();
    fn connect_info(&self) {}
}

impl AsyncRead for OperatorConnection {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for OperatorConnection {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_shutdown(cx)
    }
}

/// Serves Flight actions on the connections admitted by the control listener's mTLS boundary.
pub async fn serve_root_admin(
    backend: Arc<dyn GrantRootAdmin>, incoming: mpsc::Receiver<Box<dyn Transport>>, cancellation: CancellationToken,
) -> rtdb_value::error::Result<()> {
    let flight = FlightServiceServer::new(OperatorFlight(backend)).max_decoding_message_size(64 << 10);
    let incoming = ReceiverStream::new(incoming).map(|stream| Ok::<_, io::Error>(OperatorConnection(stream)));
    Server::builder().http2_max_header_list_size(8192).max_concurrent_streams(16).concurrency_limit_per_connection(16)
        .add_service(flight).serve_with_incoming_shutdown(incoming, cancellation.cancelled_owned()).await
        .map_err(|error| rtdb_value::error::Anomaly::new(
            rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.multi/operator-flight", error.to_string(),
        ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message as _;
    use rtdb_native_api::admin::v1 as proto;
    use rtdb_trust::{
        capability::{Coverage, LabelCoverage, PoolSigner, RootCeiling, RootSet, RootTransition},
        rights::{Right, RightSet},
    };

    #[derive(Default)]
    struct Grants(std::sync::Mutex<RootSet>);

    #[tonic::async_trait]
    impl GrantRootAdmin for Grants {
        async fn edit(&self, pool: &str, version: u64, transition: RootTransition) -> rtdb_value::error::Result<()> {
            assert_eq!(pool, "pool");
            let mut roots = self.0.lock().unwrap();
            assert_eq!(roots.version() + 1, version);
            *roots = roots.apply(transition)?;
            Ok(())
        }
    }

    #[tokio::test]
    async fn operator_flight_translates_registration_widening_and_removal() {
        use arrow_flight::flight_service_client::FlightServiceClient;

        let backend = Arc::new(Grants::default());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (admitted, incoming) = mpsc::channel::<Box<dyn Transport>>(1);
        let cancellation = CancellationToken::new();
        let server = tokio::spawn(serve_root_admin(backend.clone(), incoming, cancellation.clone()));
        let acceptor = admitted.clone();
        let connection = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            assert!(acceptor.send(Box::new(stream)).await.is_ok());
        });
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}")).unwrap().connect().await.unwrap();
        let mut flight = FlightServiceClient::new(channel);
        let signed = PoolSigner::new(1, &[3; 32]).slot().rule();
        let (pool, root_id) = ("pool".to_owned(), "custodian".to_owned());
        let narrow = RootCeiling {
            coverage: Coverage::Database { id: [1; 16], birth_key: vec![1], labels: LabelCoverage::All },
            rights: RightSet::only(Right::Read),
        };
        let wide = RootCeiling {
            coverage: Coverage::Pool,
            rights: RightSet::only(Right::Read).with(Right::Write),
        };
        let register = proto::RegisterGrantRootRequest {
            pool: pool.clone(), root_id: root_id.clone(), version: 1,
            rule: serde_json::to_vec(&signed).unwrap(),
            maximum_scope: serde_json::to_vec(&narrow).unwrap(),
        };
        let widen = proto::WidenGrantRootRequest {
            pool: pool.clone(), root_id: root_id.clone(), version: 2,
            maximum_scope: serde_json::to_vec(&wide).unwrap(),
        };
        let remove = proto::RemoveGrantRootRequest { pool: pool.clone(), root_id, version: 3 };
        let actions = [
            ("rtdb.admin.v1.RegisterGrantRoot", register.encode_to_vec()),
            ("rtdb.admin.v1.WidenGrantRoot", widen.encode_to_vec()),
            ("rtdb.admin.v1.RemoveGrantRoot", remove.encode_to_vec()),
        ];
        for ((action, body), version) in actions.into_iter().zip(1..=3) {
            let mut reply = flight.do_action(flight::Action { r#type: action.into(), body: body.into() })
                .await.unwrap().into_inner();
            let result = reply.next().await.unwrap().unwrap();
            assert_eq!(proto::GrantRootsEdited::decode(result.body).unwrap(), proto::GrantRootsEdited { pool: pool.clone(), version });
            assert!(reply.next().await.is_none());
        }
        assert!(backend.0.lock().unwrap().roots().is_empty());
        drop(flight);
        cancellation.cancel();
        drop(admitted);
        connection.await.unwrap();
        server.await.unwrap().unwrap();
    }
}
