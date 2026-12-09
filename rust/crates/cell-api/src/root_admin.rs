//! Tonic gRPC root-admin transport on admitted mTLS control connections.
//!
//! Serves `rtdb.admin.v1` grant-root administration (`ReadGrantRoots`, `RegisterGrantRoot`, `WidenGrantRoot`,
//! `RemoveGrantRoot`) over native tonic HTTP/2 without `arrow-flight`, and opens the operator's channel to it
//! ([`operator_client`]) under a certificate of the cell's control pool.

use std::{
    convert::Infallible,
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use futures::{Future, StreamExt};
use rtdb_cell::peer::Transport;
use rtdb_native_api::grant_roots::{self, GrantRootAdmin};

use rtdb_adapter_api::admin_paths;
use rtdb_wire::admin::v1 as proto;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::mpsc,
};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::{
    Request, Response, Status,
    body::Body,
    server::{Grpc, NamedService, UnaryService},
    transport::{Server, server::Connected},
};
use tonic_prost::ProstCodec;
use tower::Service;

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

#[derive(Clone)]
struct RootAdminService(Arc<dyn GrantRootAdmin>);

impl NamedService for RootAdminService {
    const NAME: &'static str = admin_paths::SERVICE;
}

impl Service<http::Request<Body>> for RootAdminService {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<std::result::Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<Body>) -> Self::Future {
        let backend = Arc::clone(&self.0);
        match req.uri().path() {
            admin_paths::READ_GRANT_ROOTS => {
                struct Method(Arc<dyn GrantRootAdmin>);
                impl UnaryService<proto::ReadGrantRootsRequest> for Method {
                    type Response = proto::GrantRootSet;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::ReadGrantRootsRequest>) -> Self::Future {
                        let backend = Arc::clone(&self.0);
                        Box::pin(async move {
                            Ok(Response::new(grant_roots::read(backend.as_ref(), request.into_inner()).await?))
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(backend), req).await)
                })
            }
            admin_paths::REGISTER_GRANT_ROOT => {
                struct Method(Arc<dyn GrantRootAdmin>);
                impl UnaryService<proto::RegisterGrantRootRequest> for Method {
                    type Response = proto::GrantRootsEdited;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::RegisterGrantRootRequest>) -> Self::Future {
                        let backend = Arc::clone(&self.0);
                        Box::pin(async move {
                            let body = prost::Message::encode_to_vec(&request.into_inner());
                            let reply = grant_roots::dispatch(backend.as_ref(), "rtdb.admin.v1.RegisterGrantRoot", body.into()).await?;
                            let edited = prost::Message::decode(reply.as_slice())
                                .map_err(|error| Status::internal(error.to_string()))?;
                            Ok(Response::new(edited))
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(backend), req).await)
                })
            }
            admin_paths::WIDEN_GRANT_ROOT => {
                struct Method(Arc<dyn GrantRootAdmin>);
                impl UnaryService<proto::WidenGrantRootRequest> for Method {
                    type Response = proto::GrantRootsEdited;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::WidenGrantRootRequest>) -> Self::Future {
                        let backend = Arc::clone(&self.0);
                        Box::pin(async move {
                            let body = prost::Message::encode_to_vec(&request.into_inner());
                            let reply = grant_roots::dispatch(backend.as_ref(), "rtdb.admin.v1.WidenGrantRoot", body.into()).await?;
                            let edited = prost::Message::decode(reply.as_slice())
                                .map_err(|error| Status::internal(error.to_string()))?;
                            Ok(Response::new(edited))
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(backend), req).await)
                })
            }
            admin_paths::REMOVE_GRANT_ROOT => {
                struct Method(Arc<dyn GrantRootAdmin>);
                impl UnaryService<proto::RemoveGrantRootRequest> for Method {
                    type Response = proto::GrantRootsEdited;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::RemoveGrantRootRequest>) -> Self::Future {
                        let backend = Arc::clone(&self.0);
                        Box::pin(async move {
                            let body = prost::Message::encode_to_vec(&request.into_inner());
                            let reply = grant_roots::dispatch(backend.as_ref(), "rtdb.admin.v1.RemoveGrantRoot", body.into()).await?;
                            let edited = prost::Message::decode(reply.as_slice())
                                .map_err(|error| Status::internal(error.to_string()))?;
                            Ok(Response::new(edited))
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(backend), req).await)
                })
            }
            _ => Box::pin(async move {
                let status = rtdb_native_api::error::anomaly(rtdb_value::error::Anomaly::from_code(
                    rtdb_value::error::Code::new("rtdb.cell-api/unimplemented", rtdb_value::error::Kind::Unsupported),
                    "Unknown grant-root admin RPC method",
                ));
                Ok(status.into_http())
            }),
        }
    }
}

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

/// The operator's grant-root administration of one cell (Pass M §3.2 `TrustRootAdmin`, reached over `rtdb.admin.v1`):
/// one HTTP/2 connection to the control process, over the TLS channel a [`rtdb_cell::peer::Dialer`] opens under its
/// control-pool certificate (`Dialer::dial_operator_http2`). The control listener hands that connection to
/// [`serve_root_admin`] only for a certificate of its own cell's control pool. Refusals come back as the control
/// process's typed anomalies.
pub struct OperatorRootAdmin {
    client: rtdb_adapter_api::RootAdminClient<tonic::transport::Channel>,
}

impl OperatorRootAdmin {
    pub async fn connect(dialer: &rtdb_cell::peer::Dialer, control: &str) -> rtdb_value::error::Result<Self> {
        let stream = std::sync::Mutex::new(Some(dialer.dial_operator_http2(control).await?));
        let connector = tower::service_fn(move |_: http::Uri| {
            let stream = stream.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).take();
            async move {
                stream
                    .map(hyper_util::rt::TokioIo::new)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::NotConnected, "The operator channel opens one connection"))
            }
        });
        let channel = tonic::transport::Endpoint::from_static("http://control.rtdb")
            .connect_with_connector(connector)
            .await
            .map_err(|error| rtdb_value::error::Anomaly::from_code(crate::errors::ROOT_ADMIN, error.to_string()))?;
        Ok(Self { client: rtdb_adapter_api::RootAdminClient::new(channel) })
    }

    /// `pool`'s published root set: its version is the one the next edit names plus one.
    pub async fn read(&mut self, pool: &str) -> rtdb_value::error::Result<proto::GrantRootSet> {
        let request = proto::ReadGrantRootsRequest { pool: pool.to_owned() };
        self.client.read_grant_roots(request).await.map(Response::into_inner).map_err(refusal)
    }

    /// Registers `root_id` under `rule` (JSON) with the ceiling `maximum_scope` (JSON) as `pool`'s root set `version`.
    pub async fn register(
        &mut self, pool: &str, version: u64, root_id: &str, rule: Vec<u8>, maximum_scope: Vec<u8>,
    ) -> rtdb_value::error::Result<proto::GrantRootsEdited> {
        let request = proto::RegisterGrantRootRequest {
            pool: pool.to_owned(), version, root_id: root_id.to_owned(), rule, maximum_scope,
        };
        self.client.register_grant_root(request).await.map(Response::into_inner).map_err(refusal)
    }

    /// Widens `root_id`'s ceiling to `maximum_scope` (JSON), strictly wider, as `pool`'s root set `version`.
    pub async fn widen(
        &mut self, pool: &str, version: u64, root_id: &str, maximum_scope: Vec<u8>,
    ) -> rtdb_value::error::Result<proto::GrantRootsEdited> {
        let request = proto::WidenGrantRootRequest { pool: pool.to_owned(), version, root_id: root_id.to_owned(), maximum_scope };
        self.client.widen_grant_root(request).await.map(Response::into_inner).map_err(refusal)
    }

    /// Removes `root_id` as `pool`'s root set `version`: every chain from it stops admitting once nodes observe it.
    pub async fn remove(&mut self, pool: &str, version: u64, root_id: &str) -> rtdb_value::error::Result<proto::GrantRootsEdited> {
        let request = proto::RemoveGrantRootRequest { pool: pool.to_owned(), version, root_id: root_id.to_owned() };
        self.client.remove_grant_root(request).await.map(Response::into_inner).map_err(refusal)
    }
}

fn refusal(status: Status) -> rtdb_value::error::Anomaly {
    rtdb_native_api::error::decode_status_anomaly(&status)
        .unwrap_or_else(|| rtdb_value::error::Anomaly::from_code(crate::errors::ROOT_ADMIN, status.message().to_owned()))
}

/// Serves grant-root admin RPCs on the connections admitted by the control listener's mTLS boundary.
pub async fn serve_root_admin(
    backend: Arc<dyn GrantRootAdmin>,
    incoming: mpsc::Receiver<Box<dyn Transport>>,
    cancellation: CancellationToken,
) -> rtdb_value::error::Result<()> {
    let incoming = ReceiverStream::new(incoming).map(|stream| Ok::<_, io::Error>(OperatorConnection(stream)));
    Server::builder()
        .http2_max_header_list_size(8192)
        .max_concurrent_streams(16)
        .concurrency_limit_per_connection(16)
        .add_service(RootAdminService(backend))
        .serve_with_incoming_shutdown(incoming, cancellation.cancelled_owned())
        .await
        .map_err(|error| {
            rtdb_value::error::Anomaly::from_code(crate::errors::ROOT_ADMIN, error.to_string())
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_trust::{
        capability::{Coverage, LabelCoverage, PoolSigner, RootCeiling, RootSet, RootTransition},
        rights::{Right, RightSet},
    };
    use tonic::client::Grpc as ClientGrpc;

    #[derive(Default)]
    struct Grants(std::sync::Mutex<RootSet>);

    #[tonic::async_trait]
    impl GrantRootAdmin for Grants {
        async fn current(&self, pool: &str) -> rtdb_value::error::Result<RootSet> {
            assert_eq!(pool, "pool");
            Ok(self.0.lock().unwrap().clone())
        }

        async fn edit(&self, pool: &str, version: u64, transition: RootTransition) -> rtdb_value::error::Result<()> {
            assert_eq!(pool, "pool");
            let mut roots = self.0.lock().unwrap();
            assert_eq!(roots.version() + 1, version);
            *roots = roots.apply(transition)?;
            Ok(())
        }
    }

    #[tokio::test]
    async fn root_admin_grpc_translates_registration_widening_and_removal() {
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
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = ClientGrpc::new(channel);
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

        client.ready().await.unwrap();
        let reg: Response<proto::GrantRootsEdited> = client
            .unary(
                Request::new(proto::RegisterGrantRootRequest {
                    pool: pool.clone(),
                    root_id: root_id.clone(),
                    version: 1,
                    rule: serde_json::to_vec(&signed).unwrap(),
                    maximum_scope: serde_json::to_vec(&narrow).unwrap(),
                }),
                http::uri::PathAndQuery::from_static(admin_paths::REGISTER_GRANT_ROOT),
                ProstCodec::default(),
            )
            .await
            .unwrap();
        assert_eq!(reg.into_inner(), proto::GrantRootsEdited { pool: pool.clone(), version: 1 });

        client.ready().await.unwrap();
        let read: Response<proto::GrantRootSet> = client
            .unary(
                Request::new(proto::ReadGrantRootsRequest { pool: pool.clone() }),
                http::uri::PathAndQuery::from_static(admin_paths::READ_GRANT_ROOTS),
                ProstCodec::default(),
            )
            .await
            .unwrap();
        let read = read.into_inner();
        assert_eq!((read.pool.as_str(), read.version), ("pool", 1));
        assert_eq!(read.roots.iter().map(|root| root.root_id.as_str()).collect::<Vec<_>>(), [root_id.as_str()]);
        assert_eq!(serde_json::from_slice::<RootCeiling>(&read.roots[0].maximum_scope).unwrap(), narrow);

        client.ready().await.unwrap();
        let widen: Response<proto::GrantRootsEdited> = client
            .unary(
                Request::new(proto::WidenGrantRootRequest {
                    pool: pool.clone(),
                    root_id: root_id.clone(),
                    version: 2,
                    maximum_scope: serde_json::to_vec(&wide).unwrap(),
                }),
                http::uri::PathAndQuery::from_static(admin_paths::WIDEN_GRANT_ROOT),
                ProstCodec::default(),
            )
            .await
            .unwrap();
        assert_eq!(widen.into_inner(), proto::GrantRootsEdited { pool: pool.clone(), version: 2 });

        client.ready().await.unwrap();
        let remove: Response<proto::GrantRootsEdited> = client
            .unary(
                Request::new(proto::RemoveGrantRootRequest { pool: pool.clone(), root_id, version: 3 }),
                http::uri::PathAndQuery::from_static(admin_paths::REMOVE_GRANT_ROOT),
                ProstCodec::default(),
            )
            .await
            .unwrap();
        assert_eq!(remove.into_inner(), proto::GrantRootsEdited { pool: pool.clone(), version: 3 });

        assert!(backend.0.lock().unwrap().roots().is_empty());
        drop(client);
        cancellation.cancel();
        drop(admitted);
        connection.await.unwrap();
        server.await.unwrap().unwrap();
    }
}
