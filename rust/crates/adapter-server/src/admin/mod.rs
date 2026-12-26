//! The passive tonic gRPC service `rtdb.admin.v1.Admin` on the pool's one HTTP/2 listener (Pass N §3.3): installation
//! creation and deletion through the cell's lifecycle route, behind the shared admission
//! ([`rtdb_grpc::admission`]). Its client is [`rtdb_adapter_api::AdminClient`].
//!
//! Each call is authorized by the host's installation administration grant ([`InstallationAdminAuthority`]) before it
//! reaches the cell.

use crate::dispatch::unary_route;

pub mod root_admin;
mod operator;
mod operator_reads;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod account_state_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admin_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod service_step;
mod cell_operator;
pub mod maintenance;

pub mod installation;
pub mod grant_roots;

use std::{
    sync::Arc,
};

use rtdb_domain::tenant::TenantSelector;
use crate::admin::installation::{InstallationAdminAction, InstallationAdminAuthority, database_id};
use crate::cell::lifecycle::InstallationLifecycle;
use rtdb_grpc::admission::{Admitted, AdmittedRoutes, Route};
use rtdb_value::{ending::{Stop, WriteState}, error::Anomaly};
use rtdb_wire::admin::v1 as proto;
use rtdb_adapter_api::admin_paths;
use service_step::{Absent, Ending};
use tonic::{
    Request, Response, Status,
    body::Body,
    server::NamedService,
};

use crate::protocol::{
    RefusalEffect, Verb, decode::data::CheckedRequestCodec, requirement::require_known_features,
    status::{WriteStatus, status_from_anomaly, status_from_external, unsupported_status, write_of},
};

const MAX_MESSAGE_BYTES: usize = admin_step::message_limit();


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
        let (authority, lifecycle) = service_step::both_parts(self.0.authority.as_ref(), self.0.lifecycle.clone()).map_err(unserved)?;
        let principal = admitted.principal();
        let deny = || crate::protocol::status::forbidden_status("Installation administration requires proved configured authority");
        admin_step::configured_account(principal.capability(), principal.proved_account()).ok_or_else(deny)?;
        let realm = lifecycle.realm().map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;
        let actor = principal.stable_actor(&realm).ok_or_else(deny)?;
        authority.authorize(&actor, action).map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;
        if let InstallationAdminAction::Delete { installation } = action {
            principal.require_erasure(installation).map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;
        }
        Ok((lifecycle, actor))
    }

    async fn create_installation(&self, request: Request<proto::CreateInstallationRequest>) -> Result<Response<proto::Installation>, WriteStatus> {
        let before = |status| WriteStatus::before(Verb::CreateInstallation, status);
        let admitted = Admitted::of(&request).map_err(before)?;
        let request = request.into_inner();
        let (lifecycle, actor) = self.admit(&admitted, InstallationAdminAction::Create { installation: &request.installation }).map_err(before)?;
        request.database_id.as_deref().map(database_id).transpose().map_err(before)?;
        let created = admitted.cancellation().run_until_cancelled(lifecycle.create_installation(request, &actor)).await;
        written(Verb::CreateInstallation, created)
    }

    async fn delete_installation(&self, request: Request<proto::DeleteInstallationRequest>) -> Result<Response<proto::ErasureProof>, WriteStatus> {
        let before = |status| WriteStatus::before(Verb::DeleteInstallation, status);
        let admitted = Admitted::of(&request).map_err(before)?;
        let request = request.into_inner();
        let (lifecycle, actor) = self.admit(&admitted, InstallationAdminAction::Delete { installation: &request.installation }).map_err(before)?;
        let proof = admitted.cancellation().run_until_cancelled(lifecycle.delete_installation(request, &actor)).await;
        written(Verb::DeleteInstallation, proof)
    }
}

fn unserved(absent: Absent) -> Status {
    unsupported_status("admin.installations", match absent {
        Absent::Authority => "Installation administration is not granted on this listener",
        Absent::Lifecycle => "The cell lifecycle is not served on this listener",
    })
}

/// The reply to a write that was handed to the cell. `answer` is absent where the call was cancelled first.
fn written<T>(verb: Verb, answer: Option<Result<T, Anomaly>>) -> Result<Response<T>, WriteStatus> {
    match service_step::ending(answer) {
        Ending::Done(done) => Ok(Response::new(done)),
        Ending::Refused(error) => Err(WriteStatus::answered(verb, error)),
        Ending::Lost => Err(WriteStatus::lost(verb)),
    }
}

impl NamedService for AdminService {
    const NAME: &'static str = admin_paths::SERVICE;
}

impl AdmittedRoutes for AdminService {
    fn route(path: &str) -> Option<Route> {
        call_at(path).map(|_| Route::Ordinary)
    }

    fn refusal(path: &str, status: Status) -> Status {
        match Verb::from_path(path) {
            Some(verb) => WriteStatus::before(verb, status).into_status(),
            None => status_from_external(status, RefusalEffect::NotApplied),
        }
    }

    fn write_state(path: &str) -> WriteState { write_of(path) }

    fn stopped(stop: Stop, write: WriteState) -> Status { status_from_anomaly(rtdb_grpc::status::stopped(stop, write), RefusalEffect::NotApplied) }
    /// No SQL statement runs here, so only the time that the caller gives limits a call.
    fn statement_time(&self, _: &str) -> Option<std::time::Duration> { None }
}

/// The one reading of a path, by which a call is both admitted and dispatched.
fn call_at(path: &str) -> Option<admin_step::Call> {
    admin_step::call_named(path == admin_paths::CREATE_INSTALLATION, path == admin_paths::DELETE_INSTALLATION)
}

fn unimplemented() -> http::Response<Body> {
    unsupported_status("admin.method", "Unknown installation method").into_http()
}

crate::dispatch::http_service!(AdminService);

impl AdminService {
    fn dispatch(&self, request: http::Request<Body>) -> crate::dispatch::HttpReply {
        if let Err(status) = require_known_features(request.headers()) {
            return Box::pin(async move { Ok(status.into_http()) });
        }
        let service = self.clone();
        match call_at(request.uri().path()) {
            Some(admin_step::Call::Create) =>
                unary_route!(service, request, create_installation, proto::CreateInstallationRequest, proto::Installation, CheckedRequestCodec::default(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES)),
            Some(admin_step::Call::Delete) =>
                unary_route!(service, request, delete_installation, proto::DeleteInstallationRequest, proto::ErasureProof, CheckedRequestCodec::default(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES)),
            None => {
                let answer = unimplemented();
                Box::pin(async move { Ok(answer) })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_installation_call_that_requires_an_unknown_feature_is_refused_by_its_name() {
        use crate::protocol::{proto::refusal::Reason, status::decode_status_refusal};
        use rtdb_adapter_api::requirement::REQUIRE_HEADER;

        let service = AdminService::new(AdminRoutes::default());
        for path in [admin_paths::CREATE_INSTALLATION, admin_paths::DELETE_INSTALLATION] {
            let request = http::Request::post(path).header(REQUIRE_HEADER, "typed.describe, typed.future").body(Body::empty()).unwrap();
            let response = service.dispatch(request).await.unwrap();
            let status = Status::from_header_map(response.headers()).expect("a refused call has its status in the headers");
            assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{path}");
            let refusal = decode_status_refusal(&status).unwrap();
            assert!(matches!(&refusal.reason, Some(Reason::Unsupported(feature)) if feature.feature == "typed.future"), "{path}");
        }
    }

    #[test]
    fn a_proved_bearer_cannot_act_as_an_installation_administrator() {
        use admin_step::configured_account;
        assert_eq!(configured_account(Some(7), Some(3)), None);
        assert_eq!(configured_account(Some(7), None::<u8>), None);
        assert_eq!(configured_account(None::<u8>, None::<u8>), None);
        assert_eq!(configured_account(None::<u8>, Some(3)), Some(3));
    }

    #[test]
    fn only_the_installation_rpcs_are_admitted_on_the_pool_listener() {
        assert_eq!(AdminService::route(admin_paths::CREATE_INSTALLATION), Some(Route::Ordinary));
        assert_eq!(AdminService::route(admin_paths::DELETE_INSTALLATION), Some(Route::Ordinary));
        assert_eq!(AdminService::route(rtdb_adapter_api::operator_paths::READ_GRANT_ROOTS), None);
    }
}
