//! The passive tonic gRPC service `rtdb.admin.v1.Admin` on the pool's one HTTP/2 listener (Pass N §3.3): deployment
//! creation and deletion through the cell's lifecycle route, behind the shared admission
//! ([`rtdb_session::admission::grpc`]), and its client ([`AdminClient`]).
//!
//! Each call is authorized by the host's deployment administration grant ([`DeploymentAdminAuthority`]) before it
//! reaches the cell. The grant-root edits the package also declares run only on the cell control listener
//! ([`crate::root_admin`]), so this listener answers them `UNIMPLEMENTED`.

use std::{
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use rtdb_auth::Principal;
use rtdb_native_api::deployment::{DeploymentAdminAction, DeploymentAdminAuthority, deployment_id};
use rtdb_session::admission::grpc::{Admitted, AdmittedRoutes, Route};
use rtdb_wire::admin::v1 as proto;
use tonic::{
    IntoRequest, Request, Response, Status,
    body::Body,
    client::GrpcService,
    codegen::{Body as HttpBody, Bytes, StdError, http::uri::PathAndQuery},
    server::{Grpc, NamedService, UnaryService},
};
use tonic_prost::ProstCodec;
use tower::Service;

use crate::protocol::{
    RefusalEffect,
    status::{cancelled_status, status_from_anomaly, status_from_external, unsupported_status},
};
use crate::routes::AdapterLifecycleRoute;

/// gRPC paths of `rtdb.admin.v1.Admin`.
pub mod admin_paths {
    pub const SERVICE: &str = "rtdb.admin.v1.Admin";
    pub const CREATE_DEPLOYMENT: &str = "/rtdb.admin.v1.Admin/CreateDeployment";
    pub const DELETE_DEPLOYMENT: &str = "/rtdb.admin.v1.Admin/DeleteDeployment";
    pub const REGISTER_GRANT_ROOT: &str = "/rtdb.admin.v1.Admin/RegisterGrantRoot";
    pub const REMOVE_GRANT_ROOT: &str = "/rtdb.admin.v1.Admin/RemoveGrantRoot";
    pub const WIDEN_GRANT_ROOT: &str = "/rtdb.admin.v1.Admin/WidenGrantRoot";
}

const MAX_MESSAGE_BYTES: usize = 1024 * 1024;

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

/// What the deployment administration drives; an absent part refuses its calls `Unsupported`.
#[derive(Clone, Default)]
pub struct AdminRoutes {
    /// The cell lifecycle route a deployment is created and dropped through.
    pub lifecycle: Option<Arc<dyn AdapterLifecycleRoute>>,
    /// The host's deployment administration grant.
    pub authority: Option<Arc<dyn DeploymentAdminAuthority<Principal>>>,
}

/// The passive tonic service of `rtdb.admin.v1.Admin`. The listener serves it only behind its admission
/// ([`rtdb_session::admission::grpc::AdmissionLayer::admit`]).
#[derive(Clone)]
pub struct AdminService(Arc<AdminRoutes>);

impl AdminService {
    pub fn new(routes: AdminRoutes) -> Self {
        Self(Arc::new(routes))
    }

    /// The lifecycle route, once the host's grant admits `action` for the call's principal.
    fn admit(&self, admitted: &Admitted, action: DeploymentAdminAction<'_>) -> Result<Arc<dyn AdapterLifecycleRoute>, Status> {
        let authority = self.0.authority.as_ref()
            .ok_or_else(|| unsupported_status("admin.deployments", "Deployment administration is not granted on this listener"))?;
        authority.authorize(admitted.principal(), action).map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;
        self.0.lifecycle.clone()
            .ok_or_else(|| unsupported_status("admin.deployments", "The cell lifecycle is not served on this listener"))
    }

    async fn create_deployment(&self, request: Request<proto::CreateDeploymentRequest>) -> Result<Response<proto::Deployment>, Status> {
        let admitted = Admitted::of(&request)?;
        let request = request.into_inner();
        let lifecycle = self.admit(&admitted, DeploymentAdminAction::Create { deployment: &request.deployment })?;
        request.database_id.as_deref().map(deployment_id).transpose()?;
        let created = admitted.cancellation().run_until_cancelled(lifecycle.create_deployment(request)).await
            .ok_or_else(|| cancelled_status(RefusalEffect::MayHaveApplied))?
            .map_err(|error| status_from_anomaly(error, RefusalEffect::MayHaveApplied))?;
        Ok(Response::new(created))
    }

    async fn delete_deployment(&self, request: Request<proto::DeleteDeploymentRequest>) -> Result<Response<proto::ErasureProof>, Status> {
        let admitted = Admitted::of(&request)?;
        let request = request.into_inner();
        let lifecycle = self.admit(&admitted, DeploymentAdminAction::Delete { deployment: &request.deployment })?;
        let proof = admitted.cancellation().run_until_cancelled(lifecycle.delete_deployment(request)).await
            .ok_or_else(|| cancelled_status(RefusalEffect::MayHaveApplied))?
            .map_err(|error| status_from_anomaly(error, RefusalEffect::MayHaveApplied))?;
        Ok(Response::new(proof))
    }
}

impl NamedService for AdminService {
    const NAME: &'static str = admin_paths::SERVICE;
}

impl AdmittedRoutes for AdminService {
    fn route(path: &str) -> Option<Route> {
        match path {
            admin_paths::CREATE_DEPLOYMENT | admin_paths::DELETE_DEPLOYMENT => Some(Route::Ordinary),
            _ => None,
        }
    }

    fn refusal(status: Status) -> Status {
        status_from_external(status, RefusalEffect::NotApplied)
    }
}

/// The answer to a path this listener does not serve: the grant-root edits run on the cell control listener.
fn unimplemented(path: &str) -> http::Response<Body> {
    let message = match path {
        admin_paths::REGISTER_GRANT_ROOT | admin_paths::REMOVE_GRANT_ROOT | admin_paths::WIDEN_GRANT_ROOT =>
            "Grant-root edits are served on the cell control listener",
        _ => "Unknown rtdb.admin.v1.Admin method",
    };
    unsupported_status("admin.method", message).into_http()
}

macro_rules! unary {
    ($service:expr, $request:expr, $handler:ident, $req:ty, $reply:ty) => {{
        struct Method(AdminService);
        impl UnaryService<$req> for Method {
            type Response = $reply;
            type Future = BoxFuture<Result<Response<$reply>, Status>>;
            fn call(&mut self, request: Request<$req>) -> Self::Future {
                let service = self.0.clone();
                Box::pin(async move { service.$handler(request).await })
            }
        }
        let service = $service;
        let request = $request;
        Box::pin(async move {
            let mut grpc = Grpc::new(ProstCodec::default())
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_MESSAGE_BYTES);
            Ok(grpc.unary(Method(service), request).await)
        })
    }};
}

impl Service<http::Request<Body>> for AdminService {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let service = self.clone();
        match request.uri().path() {
            admin_paths::CREATE_DEPLOYMENT =>
                unary!(service, request, create_deployment, proto::CreateDeploymentRequest, proto::Deployment),
            admin_paths::DELETE_DEPLOYMENT =>
                unary!(service, request, delete_deployment, proto::DeleteDeploymentRequest, proto::ErasureProof),
            path => {
                let answer = unimplemented(path);
                Box::pin(async move { Ok(answer) })
            }
        }
    }
}

/// The client of `rtdb.admin.v1.Admin`'s deployment administration, over any `GrpcService`.
#[derive(Clone, Debug)]
pub struct AdminClient<T> {
    inner: tonic::client::Grpc<T>,
}

impl<T> AdminClient<T>
where
    T: GrpcService<Body>,
    T::Error: Into<StdError>,
    T::ResponseBody: HttpBody<Data = Bytes> + Send + 'static,
    <T::ResponseBody as HttpBody>::Error: Into<StdError> + Send,
{
    pub fn new(inner: T) -> Self {
        Self { inner: tonic::client::Grpc::new(inner) }
    }

    async fn ready(&mut self) -> Result<(), Status> {
        self.inner.ready().await.map_err(|error| Status::unavailable(format!("The connection is not ready: {}", error.into())))
    }

    pub async fn create_deployment(
        &mut self, request: impl IntoRequest<proto::CreateDeploymentRequest>,
    ) -> Result<Response<proto::Deployment>, Status> {
        self.ready().await?;
        self.inner.unary(request.into_request(), PathAndQuery::from_static(admin_paths::CREATE_DEPLOYMENT), ProstCodec::default()).await
    }

    pub async fn delete_deployment(
        &mut self, request: impl IntoRequest<proto::DeleteDeploymentRequest>,
    ) -> Result<Response<proto::ErasureProof>, Status> {
        self.ready().await?;
        self.inner.unary(request.into_request(), PathAndQuery::from_static(admin_paths::DELETE_DEPLOYMENT), ProstCodec::default()).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_deployment_rpcs_are_admitted_on_the_pool_listener() {
        assert_eq!(AdminService::route(admin_paths::CREATE_DEPLOYMENT), Some(Route::Ordinary));
        assert_eq!(AdminService::route(admin_paths::DELETE_DEPLOYMENT), Some(Route::Ordinary));
        for path in [admin_paths::REGISTER_GRANT_ROOT, admin_paths::REMOVE_GRANT_ROOT, admin_paths::WIDEN_GRANT_ROOT] {
            assert_eq!(AdminService::route(path), None, "{path}");
            let answer = unimplemented(path);
            assert_eq!(answer.headers()["grpc-status"], (tonic::Code::Unimplemented as i32).to_string().as_str());
        }
    }
}
