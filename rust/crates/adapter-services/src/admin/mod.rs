//! The passive tonic gRPC service `rtdb.admin.v1.Admin` on the pool's one HTTP/2 listener (Pass N §3.3): the
//! lifecycle of named databases, from its creation to its deletion, through the cell's lifecycle route, behind the shared admission
//! ([`rtdb_grpc::admission`]). Its client is [`rtdb_adapter_api::AdminClient`].
//!
//! Named administration requires the host's grant.
//! ApplyAssignment checks the tenant's assignment capability before it reaches the same lifecycle owner.

use rtdb_adapter_server::unary_route;
use crate::verbs;
use prost::Message;
use rtdb_adapter_api::cell::v1 as cell;

pub mod root_admin;
mod operator;
mod region_admin;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admin_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod service_step;
mod cell_operator;
pub mod maintenance;

pub mod database;
pub mod grant_roots;

use std::sync::Arc;

use rtdb_domain::tenant::TenantSelector;
use crate::admin::database::{DatabaseAdminAction, DatabaseAdminAuthority, database_id};
use crate::cell::lifecycle::DatabaseLifecycle;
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
    RefusalEffect, Verb, decode::{admin::{DecodedDatabaseFork, DecodedDatabaseRestore}, cell::{DecodedResume, DecodedSuspend}, data::checked_codec}, requirement::require_known_features,
    status::{WriteStatus, status_from_anomaly, status_from_external, unsupported_status, write_of},
};

const MAX_MESSAGE_BYTES: usize = admin_step::message_limit();

/// What the database administration drives; an absent part refuses its calls `Unsupported`.
#[derive(Clone, Default)]
pub struct AdminRoutes {
    /// The writer route for a retention order under its own database grant.
    pub retention: Option<crate::data::service::DataService>,
    /// Tenant-controlled births and publication under the original assignment grant.
    pub assignments: Option<Arc<crate::cell::lifecycle::PoolLifecycle>>,
    /// The cell lifecycle route that carries out the orders.
    pub lifecycle: Option<Arc<dyn DatabaseLifecycle>>,
    /// The host's database administration grant.
    pub authority: Option<Arc<dyn DatabaseAdminAuthority>>,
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
    fn admit(&self, admitted: &Admitted, action: DatabaseAdminAction<'_>) -> Result<(Arc<dyn DatabaseLifecycle>, TenantSelector), Status> {
        let (authority, lifecycle) = service_step::both_parts(self.0.authority.as_ref(), self.0.lifecycle.clone()).map_err(unserved)?;
        let principal = admitted.principal();
        let deny = || crate::protocol::status::forbidden_status("Database administration requires proved configured authority");
        admin_step::configured_account(principal.capability(), principal.proved_account()).ok_or_else(deny)?;
        let realm = lifecycle.realm().map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;
        let actor = principal.stable_actor(&realm).ok_or_else(deny)?;
        authority.authorize(&actor, action).map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;
        if let DatabaseAdminAction::Delete { name } = action {
            principal.require_erasure(name).map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;
        }
        Ok((lifecycle, actor))
    }

    async fn advance_retention_floor(
        &self, request: Request<crate::protocol::proto::AdvanceRetentionFloorRequest>,
    ) -> Result<Response<crate::protocol::proto::AdvanceRetentionFloorReply>, WriteStatus> {
        let writer = self.0.retention.as_ref().ok_or_else(|| WriteStatus::before(
            Verb::AdvanceRetentionFloor, unsupported_status("admin.retention", "No writer route on this listener"),
        ))?;
        writer.advance_retention_floor(request).await
    }

    async fn apply_assignment(&self, request: Request<cell::AssignmentRequest>) -> Result<Response<cell::AssignmentReply>, WriteStatus> {
        use cell::{assignment_request::Order, assignment_reply::Result as Answer};
        use crate::protocol::status::unauthorized_status;

        let before = |status| WriteStatus::before(Verb::ApplyAssignment, status);
        let admitted = Admitted::of(&request).map_err(before)?;
        let body = request.into_inner();
        let _charged = crate::protocol::charge(admitted.memory(), body.encoded_len(), 32).map_err(before)?;
        let lifecycle = self.0.assignments.as_ref().ok_or_else(|| before(unsupported_status(
            "admin.assignments", "Assignment orders are not served on this listener",
        )))?;
        let principal = admitted.principal();
        let backend = principal.capability().and_then(|_| lifecycle.bind(principal))
            .ok_or_else(|| before(unauthorized_status("An assignment order requires a capability")))?;
        let order = body.order.ok_or_else(|| before(rtdb_adapter_api::status::invalid_request_status("Missing assignment order")))?;
        let answer = admitted.cancellation().run_until_cancelled(async {
            match order {
                Order::Create(order) => verbs::create(&backend, order).await.map(Answer::Created),
                Order::Fork(order) => verbs::fork(&backend, order).await.map(Answer::Forked),
                Order::DiscardFork(order) => verbs::discard_fork(&backend, order).await.map(Answer::Discarded),
                Order::Attach(order) => verbs::attach(&backend, order).await.map(Answer::Attached),
                Order::SealTerminal(order) => verbs::seal_terminal(&backend, order).await.map(Answer::Sealed),
            }
        }).await.ok_or_else(|| WriteStatus::lost(Verb::ApplyAssignment))?
            .map_err(|status| WriteStatus::of_handler(Verb::ApplyAssignment, status))?;
        Ok(Response::new(cell::AssignmentReply { result: Some(answer) }))
    }

    async fn create_database(&self, request: Request<proto::CreateDatabaseRequest>) -> Result<Response<proto::NamedDatabase>, WriteStatus> {
        let before = |status| WriteStatus::before(Verb::CreateDatabase, status);
        let admitted = Admitted::of(&request).map_err(before)?;
        let request = request.into_inner();
        let (lifecycle, actor) = self.admit(&admitted, DatabaseAdminAction::Create { name: &request.name }).map_err(before)?;
        request.database_id.as_deref().map(database_id).transpose().map_err(before)?;
        let created = admitted.cancellation().run_until_cancelled(lifecycle.create_database(request, &actor)).await;
        written(Verb::CreateDatabase, created)
    }

    async fn delete_database(&self, request: Request<proto::DeleteDatabaseRequest>) -> Result<Response<proto::ErasureProof>, WriteStatus> {
        let before = |status| WriteStatus::before(Verb::DeleteDatabase, status);
        let admitted = Admitted::of(&request).map_err(before)?;
        let request = request.into_inner();
        let (lifecycle, actor) = self.admit(&admitted, DatabaseAdminAction::Delete { name: &request.name }).map_err(before)?;
        let proof = admitted.cancellation().run_until_cancelled(lifecycle.delete_database(request, &actor)).await;
        written(Verb::DeleteDatabase, proof)
    }

    async fn fork_database(&self, request: Request<proto::ForkDatabaseRequest>) -> Result<Response<proto::NamedDatabase>, WriteStatus> {
        let before = |status| WriteStatus::before(Verb::ForkDatabase, status);
        let admitted = Admitted::of(&request).map_err(before)?;
        let order = DecodedDatabaseFork::try_from(request.into_inner()).map_err(before)?;
        let action = DatabaseAdminAction::Fork { parent: order.parent, name: order.name.as_str() };
        let (lifecycle, actor) = self.admit(&admitted, action).map_err(before)?;
        written(Verb::ForkDatabase, admitted.cancellation().run_until_cancelled(lifecycle.fork_database(order, &actor)).await)
    }

    async fn restore_database(&self, request: Request<proto::RestoreDatabaseRequest>) -> Result<Response<proto::RestoredDatabase>, WriteStatus> {
        let before = |status| WriteStatus::before(Verb::RestoreDatabase, status);
        let admitted = Admitted::of(&request).map_err(before)?;
        let order = DecodedDatabaseRestore::try_from(request.into_inner()).map_err(before)?;
        let action = DatabaseAdminAction::Restore { database: order.scope.database_id };
        let (lifecycle, actor) = self.admit(&admitted, action).map_err(before)?;
        written(Verb::RestoreDatabase, admitted.cancellation().run_until_cancelled(lifecycle.restore_database(order, &actor)).await)
    }

    async fn suspend_database(&self, request: Request<proto::SuspendDatabaseRequest>) -> Result<Response<proto::Suspension>, WriteStatus> {
        let before = |status| WriteStatus::before(Verb::SuspendDatabase, status);
        let admitted = Admitted::of(&request).map_err(before)?;
        let order = DecodedSuspend::try_from(request.into_inner()).map_err(before)?;
        let action = DatabaseAdminAction::Suspend { database: order.scope.database_id };
        let (lifecycle, actor) = self.admit(&admitted, action).map_err(before)?;
        written(Verb::SuspendDatabase, admitted.cancellation().run_until_cancelled(lifecycle.suspend_database(order, &actor)).await)
    }

    async fn resume_database(&self, request: Request<proto::ResumeDatabaseRequest>) -> Result<Response<proto::ResumedDatabase>, WriteStatus> {
        let before = |status| WriteStatus::before(Verb::ResumeDatabase, status);
        let admitted = Admitted::of(&request).map_err(before)?;
        let order = DecodedResume::try_from(request.into_inner()).map_err(before)?;
        let action = DatabaseAdminAction::Resume { database: order.scope.database_id };
        let (lifecycle, actor) = self.admit(&admitted, action).map_err(before)?;
        written(Verb::ResumeDatabase, admitted.cancellation().run_until_cancelled(lifecycle.resume_database(order, &actor)).await)
    }
}

fn unserved(absent: Absent) -> Status {
    unsupported_status("admin.databases", match absent {
        Absent::Authority => "Database administration is not granted on this listener",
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
        call_at(path).map(|call| match call {
            admin_step::Call::AdvanceRetentionFloor => Route::Writer,
            _ => Route::Ordinary,
        })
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
    admin_step::call_named(admin_step::Paths {
        floor: path == admin_paths::ADVANCE_RETENTION_FLOOR,
        assignment: path == admin_paths::APPLY_ASSIGNMENT,
        create: path == admin_paths::CREATE_DATABASE,
        delete: path == admin_paths::DELETE_DATABASE,
        fork: path == admin_paths::FORK_DATABASE,
        restore: path == admin_paths::RESTORE_DATABASE,
        suspend: path == admin_paths::SUSPEND_DATABASE,
        resume: path == admin_paths::RESUME_DATABASE,
    })
}

fn unimplemented() -> http::Response<Body> {
    unsupported_status("admin.method", "Unknown database administration method").into_http()
}

rtdb_adapter_server::http_service!(AdminService);

impl AdminService {
    fn dispatch(&self, request: http::Request<Body>) -> rtdb_adapter_server::dispatch::HttpReply {
        if let Err(status) = require_known_features(request.headers()) {
            return Box::pin(async move { Ok(status.into_http()) });
        }
        self.serve(request)
    }

    /// Runs the handler of the call that the path names.
    fn serve(&self, request: http::Request<Body>) -> rtdb_adapter_server::dispatch::HttpReply {
        let service = self.clone();
        match call_at(request.uri().path()) {
            Some(admin_step::Call::AdvanceRetentionFloor) =>
                unary_route!(service, request, advance_retention_floor, crate::protocol::proto::AdvanceRetentionFloorRequest, crate::protocol::proto::AdvanceRetentionFloorReply, checked_codec()),
            Some(admin_step::Call::Assignment) =>
                unary_route!(service, request, apply_assignment, cell::AssignmentRequest, cell::AssignmentReply, crate::protocol::decode::data::checked_codec()),
            Some(admin_step::Call::Create) =>
                unary_route!(service, request, create_database, proto::CreateDatabaseRequest, proto::NamedDatabase, checked_codec(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES)),
            Some(admin_step::Call::Delete) =>
                unary_route!(service, request, delete_database, proto::DeleteDatabaseRequest, proto::ErasureProof, checked_codec(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES)),
            Some(admin_step::Call::Fork) =>
                unary_route!(service, request, fork_database, proto::ForkDatabaseRequest, proto::NamedDatabase, checked_codec(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES)),
            Some(admin_step::Call::Restore) =>
                unary_route!(service, request, restore_database, proto::RestoreDatabaseRequest, proto::RestoredDatabase, checked_codec(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES)),
            Some(admin_step::Call::Suspend) =>
                unary_route!(service, request, suspend_database, proto::SuspendDatabaseRequest, proto::Suspension, checked_codec(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES)),
            Some(admin_step::Call::Resume) =>
                unary_route!(service, request, resume_database, proto::ResumeDatabaseRequest, proto::ResumedDatabase, checked_codec(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES)),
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

    const PATHS: [&str; 8] = [
        admin_paths::ADVANCE_RETENTION_FLOOR,
        admin_paths::APPLY_ASSIGNMENT,
        admin_paths::CREATE_DATABASE, admin_paths::DELETE_DATABASE, admin_paths::FORK_DATABASE,
        admin_paths::RESTORE_DATABASE, admin_paths::SUSPEND_DATABASE, admin_paths::RESUME_DATABASE,
    ];

    #[tokio::test]
    async fn a_database_call_that_requires_an_unknown_feature_is_refused_by_its_name() {
        use crate::protocol::{proto::refusal::Reason, status::decode_status_refusal};
        use rtdb_adapter_api::requirement::REQUIRE_HEADER;

        let service = AdminService::new(AdminRoutes::default());
        for path in PATHS {
            let request = http::Request::post(path).header(REQUIRE_HEADER, "typed.describe, typed.future").body(Body::empty()).unwrap();
            let response = service.dispatch(request).await.unwrap();
            let status = Status::from_header_map(response.headers()).expect("a refused call has its status in the headers");
            assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{path}");
            let refusal = decode_status_refusal(&status).unwrap();
            assert!(matches!(&refusal.reason, Some(Reason::Unsupported(feature)) if feature.feature == "typed.future"), "{path}");
        }
    }

    #[test]
    fn a_proved_bearer_cannot_act_as_a_database_administrator() {
        use admin_step::configured_account;
        assert_eq!(configured_account(Some(7), Some(3)), None);
        assert_eq!(configured_account(Some(7), None::<u8>), None);
        assert_eq!(configured_account(None::<u8>, None::<u8>), None);
        assert_eq!(configured_account(None::<u8>, Some(3)), Some(3));
    }

    #[test]
    fn only_the_database_rpcs_are_admitted_on_the_pool_listener() {
        for path in PATHS {
            let route = if path == admin_paths::ADVANCE_RETENTION_FLOOR { Route::Writer } else { Route::Ordinary };
            assert_eq!(AdminService::route(path), Some(route), "{path}");
        }
        assert_eq!(AdminService::route(rtdb_adapter_api::operator_paths::READ_GRANT_ROOTS), None);
    }
}
