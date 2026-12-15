//! Tonic gRPC operator transport on admitted mTLS control connections.
//!
//! Serves `rtdb.admin.v1` grant root administration and terminal principal revocation.
//! [`OperatorRootAdmin`] opens a channel under a certificate of the cell's control pool.
//! The same channel serves `rtdb.cell.v1.Cell` cell account reads and edits.

use std::{
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use futures::StreamExt;
use rtdb_net::NetStream;
use rtdb_trust::operator::FramedOperator;
use crate::admin::grant_roots::{self, GrantRootAdmin};
use crate::protocol::status::{RefusalEffect, internal_status};

use rtdb_adapter_api::admin_paths;
use rtdb_cell::control::ControlPlane;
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
    server::NamedService,
    transport::{Server, server::Connected},
};
use tonic_prost::ProstCodec;


#[derive(Clone)]
struct RootAdminService {
    roots: Arc<dyn GrantRootAdmin>,
    control: Option<Arc<ControlPlane>>,
}

impl NamedService for RootAdminService {
    const NAME: &'static str = admin_paths::SERVICE;
}

crate::dispatch::http_service!(RootAdminService);

impl RootAdminService {
    async fn read(&self, request: Request<proto::ReadGrantRootsRequest>) -> Result<Response<proto::GrantRootSet>, Status> {
        Ok(Response::new(grant_roots::read(self.roots.as_ref(), request.into_inner()).await?))
    }

    async fn edit<M: prost::Message>(&self, request: Request<M>, name: &str) -> Result<Response<proto::GrantRootsEdited>, Status> {
        let body = request.into_inner().encode_to_vec();
        let reply = grant_roots::dispatch(self.roots.as_ref(), name, body.into()).await?;
        let edited = prost::Message::decode(reply.as_slice())
            .map_err(|error| internal_status(error.to_string(), RefusalEffect::MayHaveApplied))?;
        Ok(Response::new(edited))
    }

    async fn revoke(&self, request: Request<proto::RevokePrincipalRequest>) -> Result<Response<proto::PrincipalRevoked>, Status> {
        let control = self.control.as_ref().ok_or_else(|| rtdb_grpc::status::unavailable("Cell Control is unavailable"))?;
        let request = request.into_inner();
        let principal = request.principal.as_slice().try_into()
            .map_err(|_| rtdb_adapter_api::status::invalid_request_status("A terminal revocation needs a 32-byte principal"))?;
        let revocation_id = control.revoke_principal(principal).await
            .map_err(|error| crate::protocol::status::status_from_verb_anomaly(crate::protocol::Verb::RevokePrincipal, error, true))?;
        Ok(Response::new(proto::PrincipalRevoked {
            principal: request.principal,
            revocation_id: revocation_id.into_bytes().to_vec(),
        }))
    }

    fn dispatch(&self, req: http::Request<Body>) -> crate::dispatch::HttpReply {
        use crate::dispatch::{streaming_route, unary_route};

        let service = self.clone();
        match req.uri().path() {
            admin_paths::READ_GRANT_ROOTS => unary_route!(
                service, req, read, proto::ReadGrantRootsRequest, proto::GrantRootSet,
                ProstCodec::default(), None, None
            ),
            admin_paths::REGISTER_GRANT_ROOT => streaming_route!(
                unary, req, move |request: Request<proto::RegisterGrantRootRequest>| async move {
                    service.edit(request, "rtdb.admin.v1.RegisterGrantRoot").await
                }, ProstCodec::default(), None, None
            ),
            admin_paths::WIDEN_GRANT_ROOT => streaming_route!(
                unary, req, move |request: Request<proto::WidenGrantRootRequest>| async move {
                    service.edit(request, "rtdb.admin.v1.WidenGrantRoot").await
                }, ProstCodec::default(), None, None
            ),
            admin_paths::REMOVE_GRANT_ROOT => streaming_route!(
                unary, req, move |request: Request<proto::RemoveGrantRootRequest>| async move {
                    service.edit(request, "rtdb.admin.v1.RemoveGrantRoot").await
                }, ProstCodec::default(), None, None
            ),
            admin_paths::REVOKE_PRINCIPAL => unary_route!(
                service, req, revoke, proto::RevokePrincipalRequest, proto::PrincipalRevoked,
                ProstCodec::default(), Some(1024), None
            ),
            _ => Box::pin(async move {
                let status = rtdb_wire::grpc::anomaly(rtdb_value::error::Anomaly::from_code(
                    rtdb_value::error::Code::new("rtdb.cell-api/unimplemented", rtdb_value::error::Kind::Unsupported(rtdb_value::error::UnsupportedKind::Unsupported)),
                    "Unknown grant-root admin RPC method",
                ));
                Ok(status.into_http())
            }),
        }
    }
}

/// One admitted operator connection; tonic places its proved actor in every request's extensions.
struct OperatorConnection(NetStream, FramedOperator);

impl Connected for OperatorConnection {
    type ConnectInfo = FramedOperator;
    fn connect_info(&self) -> FramedOperator { self.1.clone() }
}

impl AsyncRead for OperatorConnection {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for OperatorConnection {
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

/// The operator's administration of one cell's grant root set (Pass M §3.2 `TrustRootAdmin`, reached over `rtdb.admin.v1`):
/// one HTTP/2 connection to the control process, over the TLS channel a [`rtdb_cell::peer::Dialer`] opens under its
/// control-pool certificate (`Dialer::dial_operator_http2`). The control listener hands that connection to
/// [`serve_operator`] only for a certificate of its own cell's control pool. Refusals come back as the control
/// process's typed anomalies.
pub struct OperatorRootAdmin {
    client: rtdb_adapter_api::RootAdminClient<tonic::transport::Channel>,
}

impl OperatorRootAdmin {
    pub async fn connect(dialer: &rtdb_cell::peer::Dialer, control: &str) -> rtdb_value::error::Result<Self> {
        let channel = connect_operator(dialer, control).await?;
        Ok(Self { client: rtdb_adapter_api::RootAdminClient::new(channel) })
    }

    /// The cell's published root set: its version is the one the next edit names plus one.
    pub async fn read(&mut self) -> rtdb_value::error::Result<proto::GrantRootSet> {
        self.client.read_grant_roots(proto::ReadGrantRootsRequest {}).await.map(Response::into_inner).map_err(refusal)
    }

    /// Registers `root_id` under `rule` (JSON) with the ceiling `maximum_scope` (JSON) as the cell's root set `version`.
    pub async fn register(
        &mut self, version: u64, root_id: &str, rule: Vec<u8>, maximum_scope: Vec<u8>,
    ) -> rtdb_value::error::Result<proto::GrantRootsEdited> {
        let request = proto::RegisterGrantRootRequest { version, root_id: root_id.to_owned(), rule, maximum_scope };
        self.client.register_grant_root(request).await.map(Response::into_inner).map_err(refusal)
    }

    /// Widens `root_id`'s ceiling to `maximum_scope` (JSON), strictly wider, as the cell's root set `version`.
    pub async fn widen(
        &mut self, version: u64, root_id: &str, maximum_scope: Vec<u8>,
    ) -> rtdb_value::error::Result<proto::GrantRootsEdited> {
        let request = proto::WidenGrantRootRequest { version, root_id: root_id.to_owned(), maximum_scope };
        self.client.widen_grant_root(request).await.map(Response::into_inner).map_err(refusal)
    }

    /// Removes `root_id` as the cell's root set `version`: every chain from it stops admitting in every pool once its
    /// nodes observe it.
    pub async fn remove(&mut self, version: u64, root_id: &str) -> rtdb_value::error::Result<proto::GrantRootsEdited> {
        let request = proto::RemoveGrantRootRequest { version, root_id: root_id.to_owned() };
        self.client.remove_grant_root(request).await.map(Response::into_inner).map_err(refusal)
    }
}

/// Opens a channel for the operator RPCs, including the cell account reads and edits on `CellClient`.
pub async fn connect_operator(
    dialer: &rtdb_cell::peer::Dialer, control: &str,
) -> rtdb_value::error::Result<tonic::transport::Channel> {
    let stream = std::sync::Mutex::new(Some(dialer.dial_operator_http2(control).await?));
    let connector = tower::service_fn(move |_: http::Uri| {
        let stream = stream.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).take();
        async move {
            stream
                .map(hyper_util::rt::TokioIo::new)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotConnected, "The operator channel opens one connection"))
        }
    });
    tonic::transport::Endpoint::from_static("http://control.rtdb")
        .connect_with_connector(connector)
        .await
        .map_err(|error| rtdb_value::error::Anomaly::from_code(crate::protocol::errors::ROOT_ADMIN, error.to_string()))
}

fn refusal(status: Status) -> rtdb_value::error::Anomaly {
    rtdb_wire::grpc::decode_status_anomaly(&status)
        .unwrap_or_else(|| rtdb_value::error::Anomaly::from_code(crate::protocol::errors::ROOT_ADMIN, status.message().to_owned()))
}

use rtdb_cell::lifecycle::region_recovery::OperatorRecovery;

/// Serves operator RPCs on the connections admitted by the control listener's mTLS boundary.
pub async fn serve_operator(
    backend: Arc<dyn GrantRootAdmin>,
    cell: Option<(Arc<rtdb_cell::control::ControlPlane>, Option<rtdb_domain::cell_account::AccountId>)>,
    recovery: OperatorRecovery,
    incoming: mpsc::Receiver<rtdb_cell::peer::AdmittedOperatorStream>,
    cancellation: CancellationToken,
) -> rtdb_value::error::Result<()> {
    let incoming = ReceiverStream::new(incoming)
        .map(|admitted| Ok::<_, io::Error>(OperatorConnection(admitted.stream, admitted.operator)));
    let fence_control = cell.as_ref().map(|(plane, _)| Arc::clone(plane));
    Server::builder()
        .http2_max_header_list_size(8192)
        .max_concurrent_streams(16)
        .concurrency_limit_per_connection(16)
        .add_service(RootAdminService { roots: backend, control: fence_control.clone() })
        .add_service(super::cell_operator::CellOperatorService { accounts: cell, recovery })
        .add_service(super::operator_fences::OperatorFences(fence_control))
        .serve_with_incoming_shutdown(incoming, cancellation.cancelled_owned())
        .await
        .map_err(|error| {
            rtdb_value::error::Anomaly::from_code(crate::protocol::errors::ROOT_ADMIN, error.to_string())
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
        async fn current(&self) -> rtdb_value::error::Result<RootSet> {
            Ok(self.0.lock().unwrap().clone())
        }

        async fn edit(&self, version: u64, transition: RootTransition) -> rtdb_value::error::Result<()> {
            let mut roots = self.0.lock().unwrap();
            assert_eq!(roots.version() + 1, version);
            *roots = roots.apply(transition)?;
            Ok(())
        }
    }

    #[tokio::test]
    async fn root_admin_grpc_translates_registration_widening_and_removal() {
        let backend = Arc::new(Grants::default());
        use rtdb_net::Network;
        let network = rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic());
        let mut listener = network.bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let address = listener.local_addr();
        let (admitted, incoming) = mpsc::channel::<rtdb_cell::peer::AdmittedOperatorStream>(1);
        let cancellation = CancellationToken::new();
        let server = tokio::spawn(serve_operator(backend.clone(), None, OperatorRecovery::Disabled, incoming, cancellation.clone()));
        let acceptor = admitted.clone();
        let connection = tokio::spawn(async move {
            let stream = listener.accept().await.unwrap();
            let cell = rtdb_domain::names::CellName::try_from("cell".to_owned()).unwrap();
            assert!(acceptor.send(rtdb_cell::peer::AdmittedOperatorStream::fixture(cell, stream)).await.is_ok());
        });
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = ClientGrpc::new(channel);
        let signed = PoolSigner::new(1, &[3; 32]).slot().rule();
        let root_id = "custodian".to_owned();
        let narrow = RootCeiling {
            pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
            coverage: Coverage::Database { id: [1; 16], birth_key: vec![1], labels: LabelCoverage::All },
            rights: RightSet::only(Right::Read),
        };
        let wide = RootCeiling {
            pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
            coverage: Coverage::Cell,
            rights: RightSet::only(Right::Read).with(Right::Write),
        };

        client.ready().await.unwrap();
        let reg: Response<proto::GrantRootsEdited> = client
            .unary(
                Request::new(proto::RegisterGrantRootRequest {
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
        assert_eq!(reg.into_inner(), proto::GrantRootsEdited { version: 1 });

        client.ready().await.unwrap();
        let read: Response<proto::GrantRootSet> = client
            .unary(
                Request::new(proto::ReadGrantRootsRequest {}),
                http::uri::PathAndQuery::from_static(admin_paths::READ_GRANT_ROOTS),
                ProstCodec::default(),
            )
            .await
            .unwrap();
        let read = read.into_inner();
        assert_eq!(read.version, 1);
        assert_eq!(read.roots.iter().map(|root| root.root_id.as_str()).collect::<Vec<_>>(), [root_id.as_str()]);
        assert_eq!(serde_json::from_slice::<RootCeiling>(&read.roots[0].maximum_scope).unwrap(), narrow);

        client.ready().await.unwrap();
        let widen: Response<proto::GrantRootsEdited> = client
            .unary(
                Request::new(proto::WidenGrantRootRequest {
                    root_id: root_id.clone(),
                    version: 2,
                    maximum_scope: serde_json::to_vec(&wide).unwrap(),
                }),
                http::uri::PathAndQuery::from_static(admin_paths::WIDEN_GRANT_ROOT),
                ProstCodec::default(),
            )
            .await
            .unwrap();
        assert_eq!(widen.into_inner(), proto::GrantRootsEdited { version: 2 });

        client.ready().await.unwrap();
        let remove: Response<proto::GrantRootsEdited> = client
            .unary(
                Request::new(proto::RemoveGrantRootRequest { root_id, version: 3 }),
                http::uri::PathAndQuery::from_static(admin_paths::REMOVE_GRANT_ROOT),
                ProstCodec::default(),
            )
            .await
            .unwrap();
        assert_eq!(remove.into_inner(), proto::GrantRootsEdited { version: 3 });

        assert!(backend.0.lock().unwrap().roots().is_empty());
        drop(client);
        cancellation.cancel();
        drop(admitted);
        connection.await.unwrap();
        server.await.unwrap().unwrap();
    }
}
