//! The passive tonic gRPC service `rtdb.admin.v1.Admin` on the pool's one HTTP/2 listener (Pass N §3.3): installation
//! creation and deletion through the cell's lifecycle route, behind the shared admission
//! ([`rtdb_grpc::admission`]). Its client is [`rtdb_adapter_api::AdminClient`].
//!
//! Each call is authorized by the host's installation administration grant ([`InstallationAdminAuthority`]) before it
//! reaches the cell. The grant-root reads and edits the package also declares run only on the cell control listener
//! ([`root_admin`]), so this listener answers them `UNIMPLEMENTED`.

pub mod root_admin;
mod cell_operator;
mod operator_fences;

pub mod installation;
pub mod grant_roots;

use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
};

use rtdb_value::tenant::TenantSelector;
use crate::admin::installation::{InstallationAdminAction, InstallationAdminAuthority, database_id};
use rtdb_adapter_cell::lifecycle::InstallationLifecycle;
use rtdb_grpc::admission::{Admitted, AdmittedRoutes, Route};
use rtdb_wire::admin::v1 as proto;
use rtdb_adapter_api::admin_paths;
use tonic::{
    Request, Response, Status,
    body::Body,
    server::{Grpc, NamedService, UnaryService},
};
use tonic_prost::ProstCodec;

use rtdb_adapter_protocol::{
    RefusalEffect,
    status::{cancelled_status, status_from_anomaly, status_from_external, unsupported_status},
};

const MAX_MESSAGE_BYTES: usize = 1024 * 1024;

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

/// What the installation administration drives; an absent part refuses its calls `Unsupported`.
#[derive(Clone, Default)]
pub struct AdminRoutes {
    /// The cell lifecycle route used to create and drop installations.
    pub lifecycle: Option<Arc<dyn InstallationLifecycle>>,
    /// The host's installation administration grant.
    pub authority: Option<Arc<dyn InstallationAdminAuthority>>,
}

/// The passive tonic service of `rtdb.admin.v1.Admin`. The listener serves it only behind its admission
/// ([`rtdb_grpc::admission::AdmissionLayer::admit`]).
#[derive(Clone)]
pub struct AdminService(Arc<AdminRoutes>);

impl AdminService {
    pub fn new(routes: AdminRoutes) -> Self {
        Self(Arc::new(routes))
    }

    /// The lifecycle route, once the host's grant admits `action` for the call's principal.
    fn admit(&self, admitted: &Admitted, action: InstallationAdminAction<'_>) -> Result<(Arc<dyn InstallationLifecycle>, TenantSelector), Status> {
        let authority = self.0.authority.as_ref()
            .ok_or_else(|| unsupported_status("admin.installations", "Installation administration is not granted on this listener"))?;
        let lifecycle = self.0.lifecycle.clone()
            .ok_or_else(|| unsupported_status("admin.installations", "The cell lifecycle is not served on this listener"))?;
        let principal = admitted.principal();
        let deny = || rtdb_adapter_protocol::status::forbidden_status("Installation administration requires proved configured authority");
        if principal.capability().is_some() || principal.proved_account().is_none() {
            return Err(deny());
        }
        let realm = lifecycle.realm().map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;
        let actor = TenantSelector::from_member(&realm, principal.tenant_member().ok_or_else(deny)?).ok_or_else(deny)?;
        authority.authorize(&actor, action).map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;
        if let InstallationAdminAction::Delete { installation } = action {
            principal.require_erasure(installation).map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;
        }
        Ok((lifecycle, actor))
    }

    async fn create_installation(&self, request: Request<proto::CreateInstallationRequest>) -> Result<Response<proto::Installation>, Status> {
        let admitted = Admitted::of(&request)?;
        let request = request.into_inner();
        let (lifecycle, actor) = self.admit(&admitted, InstallationAdminAction::Create { installation: &request.installation })?;
        request.database_id.as_deref().map(database_id).transpose()?;
        let created = admitted.cancellation().run_until_cancelled(lifecycle.create_installation(request, &actor)).await
            .ok_or_else(|| cancelled_status(RefusalEffect::MayHaveApplied))?
            .map_err(|error| status_from_anomaly(error, RefusalEffect::MayHaveApplied))?;
        Ok(Response::new(created))
    }

    async fn delete_installation(&self, request: Request<proto::DeleteInstallationRequest>) -> Result<Response<proto::ErasureProof>, Status> {
        let admitted = Admitted::of(&request)?;
        let request = request.into_inner();
        let (lifecycle, actor) = self.admit(&admitted, InstallationAdminAction::Delete { installation: &request.installation })?;
        let proof = admitted.cancellation().run_until_cancelled(lifecycle.delete_installation(request, &actor)).await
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
            admin_paths::CREATE_INSTALLATION | admin_paths::DELETE_INSTALLATION => Some(Route::Ordinary),
            _ => None,
        }
    }

    fn refusal(status: Status) -> Status {
        status_from_external(status, RefusalEffect::NotApplied)
    }
}

/// The answer to a path this listener does not serve: the grant-root reads and edits run on the cell control listener.
fn unimplemented(path: &str) -> http::Response<Body> {
    let message = match path {
        admin_paths::READ_GRANT_ROOTS
        | admin_paths::REGISTER_GRANT_ROOT
        | admin_paths::REMOVE_GRANT_ROOT
        | admin_paths::WIDEN_GRANT_ROOT => "Grant-root reads and edits are served on the cell control listener",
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

crate::dispatch::http_service!(AdminService);

impl AdminService {
    fn dispatch(&self, request: http::Request<Body>) -> crate::dispatch::HttpReply {
        let service = self.clone();
        match request.uri().path() {
            admin_paths::CREATE_INSTALLATION =>
                unary!(service, request, create_installation, proto::CreateInstallationRequest, proto::Installation),
            admin_paths::DELETE_INSTALLATION =>
                unary!(service, request, delete_installation, proto::DeleteInstallationRequest, proto::ErasureProof),
            path => {
                let answer = unimplemented(path);
                Box::pin(async move { Ok(answer) })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_installation_rpcs_are_admitted_on_the_pool_listener() {
        assert_eq!(AdminService::route(admin_paths::CREATE_INSTALLATION), Some(Route::Ordinary));
        assert_eq!(AdminService::route(admin_paths::DELETE_INSTALLATION), Some(Route::Ordinary));
        for path in [
            admin_paths::READ_GRANT_ROOTS, admin_paths::REGISTER_GRANT_ROOT, admin_paths::REMOVE_GRANT_ROOT,
            admin_paths::WIDEN_GRANT_ROOT,
        ] {
            assert_eq!(AdminService::route(path), None, "{path}");
            let answer = unimplemented(path);
            assert_eq!(answer.headers()["grpc-status"], (tonic::Code::Unimplemented as i32).to_string().as_str());
        }
    }
}
