//! Directory and lifecycle observations and the watch session on the client listener.
//! The router reads the same directory through the authenticated peer service.

use crate::protocol::charge;
use rtdb_adapter_server::{streaming_route, unary_route};

use std::{
    future::Future,
    sync::Arc,
};

use futures::{Stream, StreamExt, stream::BoxStream};
use prost::Message;
use rtdb_adapter_api::cell_paths;
use rtdb_adapter_api::evidence::recovery_certificate::CellCoverageRead;
use rtdb_auth::{Principal, Right};
use rtdb_database::delivery::cleared::{Cleared, NoErasable};
use logkeeper_effects::{Monotonic, WallClock};
use rtdb_auth::chain::ChainAdmission;
use rtdb_grpc::{
    admission::{Admitted, AdmittedRoutes, Route},
    origin::RequestOrigin,
};
use rtdb_value::ending::{Stop, WriteState};
use tonic::{
    Request, Response, Status, Streaming,
    body::Body,
    server::NamedService,
};

use crate::verbs::{self, WatchFrame, WatchSubscription};
use crate::protocol::release::{UnaryAnswer, released_reply};
use crate::protocol::{
    RefusalEffect, Verb, proto, requirement::require_known_features,
    status::{
        WriteStatus, cancelled_status, forbidden_status, settled_refusal, status_from_anomaly, status_from_external, status_from_refusal,
        unauthorized_status, unsupported_status, write_of,
    },
    watch_bytes_refusal, watch_memory, watch_subscription_refusal,
};
use crate::cell::heads::route::{BoundHeads, NodeHeads};
use crate::cell::lifecycle::{BoundLifecycle, PoolLifecycle};
use call_step::{Carriage, CellCall, ToCapability, carriage, to_capability};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod call_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod service_step;

/// The largest request or reply message the service decodes or encodes.
pub const MAX_MESSAGE_BYTES: usize = crate::protocol::change_feed::MAX_GRPC_MESSAGE_BYTES;
type Replies<T> = BoxStream<'static, Result<T, Status>>;

/// The cell routes one node serves; an absent route's calls are refused `Unsupported`.
#[derive(Clone, Default)]
pub struct CellRoutes {
    /// Suspension and fork observations under the admitted assignment grant.
    pub lifecycle: Option<Arc<PoolLifecycle>>,
    /// The directory reads and the watch session.
    pub heads: Option<Arc<NodeHeads>>,
    pub recovery_coverage: Option<Arc<dyn CellCoverageRead>>,
}

struct Inner {
    routes: CellRoutes,
    /// Admits the capability chain a watch subscription presents of its own; absent, such a subscription is refused.
    chains: Option<ChainAdmission>,
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
}

/// The passive tonic service of `rtdb.cell.v1.Cell`. The listener serves it only behind its admission
/// ([`rtdb_grpc::admission::AdmissionLayer::admit`]).
#[derive(Clone)]
pub struct CellService(Arc<Inner>);

impl CellService {
    /// `chains` is the listener admission's ([`rtdb_grpc::admission::AdmissionLayer::chains`]).
    pub fn new(routes: CellRoutes, chains: Option<ChainAdmission>, monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>) -> Self {
        Self(Arc::new(Inner { routes, chains, monotonic, wall }))
    }
}

impl NamedService for CellService {
    const NAME: &'static str = cell_paths::SERVICE;
}

const CELL_CALLS: &[(&str, CellCall)] = &[
    (cell_paths::WATCH_SESSION, CellCall::WatchSession),
    (cell_paths::HEADS, CellCall::Heads),
    (cell_paths::SEALS_AFTER, CellCall::SealsAfter),
    (cell_paths::RESTORE_CHAIN, CellCall::RestoreChain),
    (cell_paths::FORK_FILTER_OPENING, CellCall::ForkFilterOpening),
    (cell_paths::ARMED_DEADLINES, CellCall::ArmedDeadlines),
    (cell_paths::FIRED_DEADLINES, CellCall::FiredDeadlines),
    (cell_paths::SERVING_SCOPE, CellCall::ServingScope),
    (cell_paths::WRITER_CONTINUATION, CellCall::WriterContinuation),
    (cell_paths::DATABASE_END, CellCall::DatabaseEnd),
    (cell_paths::CONFIRM_SCOPES, CellCall::ConfirmScopes),
    (cell_paths::READ_SUSPENSION, CellCall::ReadSuspension),
    (cell_paths::LIST_FORKS, CellCall::ListForks),
];

fn cell_call(path: &str) -> Option<CellCall> {
    CELL_CALLS.iter().find_map(|&(known, call)| (known == path).then_some(call))
}

impl AdmittedRoutes for CellService {
    fn route(path: &str) -> Option<Route> {
        Some(match carriage(cell_call(path)?) {
            Carriage::Watch => Route::Watch,
            Carriage::Ordinary => Route::Ordinary,
        })
    }

    fn refusal(path: &str, status: Status) -> Status {
        let verb = Verb::from_path(path);
        if service_step::refusal_wraps_write_verb(verb.is_some()) {
            if let Some(verb) = verb {
                return WriteStatus::before(verb, status).into_status();
            }
        }
        status_from_external(status, RefusalEffect::NotApplied)
    }

    fn write_state(path: &str) -> WriteState { write_of(path) }

    fn stopped(stop: Stop, write: WriteState) -> Status { status_from_anomaly(rtdb_grpc::status::stopped(stop, write), RefusalEffect::NotApplied) }
    /// No SQL statement runs here, so only the time that the caller gives limits a call.
    fn statement_time(&self, _: &str) -> Option<std::time::Duration> { None }
}

/// Runs `work` until the call is cancelled.
async fn run<T>(admitted: &Admitted, work: impl Future<Output = T>, effect: RefusalEffect) -> Result<T, Status> {
    admitted.cancellation().run_until_cancelled(work).await.ok_or_else(|| cancelled_status(effect))
}

async fn next<T>(admitted: &Admitted, replies: &mut (impl Stream<Item = Result<T, Status>> + Unpin)) -> Result<Option<T>, Status> {
    run(admitted, replies.next(), RefusalEffect::NotApplied).await?
        .transpose()
        .map_err(|error| status_from_external(error, RefusalEffect::NotApplied))
}

/// What the call asks of a capability, before the request is read. The directory routes check a configured principal.
fn capability_admits(admitted: &Admitted, call: CellCall) -> Result<(), Status> {
    let capability = admitted.principal().capability();
    if !service_step::capability_check_needed(capability.is_some()) { return Ok(()); }
    let Some(capability) = capability else { return Ok(()) };
    match to_capability(call, capability.rights().contains(Right::Read)) {
        ToCapability::Served => Ok(()),
        ToCapability::NeedsRead => Err(forbidden_status("The capability does not grant read access")),
        ToCapability::Refused => Err(forbidden_status("The capability does not admit this cell call")),
    }
}

macro_rules! lifecycle_read {
    ($(#[$doc:meta])* $name:ident, $verb:ident, $request:ty, $reply:ty) => {
        $(#[$doc])*
        async fn $name(&self, request: Request<$request>) -> Result<Response<$reply>, WriteStatus> {
            let before = |status| WriteStatus::before(Verb::$verb, status);
            let admitted = Admitted::of(&request).map_err(before)?;
            let body = request.into_inner();
            let _charged = charge(admitted.memory(), body.encoded_len(), 32).map_err(before)?;
            let backend = self.lifecycle(&admitted).map_err(before)?;
            let backend = backend.reads();
            let answer = admitted.cancellation().run_until_cancelled(verbs::$name(&backend, body)).await
                .ok_or_else(|| WriteStatus::lost(Verb::$verb))?;
            Ok(Response::new(answer.map_err(|status| WriteStatus::of_handler(Verb::$verb, status))?))
        }
    };
}

impl CellService {
    /// The directory backend bound to the call's principal and writer epoch.
    fn directory(&self, admitted: &Admitted, writer_epoch: Option<u64>) -> Result<BoundHeads, Status> {
        let route = self.0.routes.heads.as_ref()
            .ok_or_else(|| unsupported_status("cell.directory", "Cell directory reads are not served on this listener"))?;
        Ok(route.bind(Arc::clone(admitted.principal()), writer_epoch))
    }

    /// The lifecycle backend bound to the capability admitted on this listener.
    fn lifecycle(&self, admitted: &Admitted) -> Result<BoundLifecycle, Status> {
        let route = self.0.routes.lifecycle.as_ref()
            .ok_or_else(|| unsupported_status("cell.lifecycle", "The cell lifecycle is not served on this listener"))?;
        route.bind(admitted.principal()).ok_or_else(|| unauthorized_status("The cell lifecycle requires a capability"))
    }

    fn released<T>(&self, answer: UnaryAnswer<T>) -> Result<Response<T>, Status> {
        Ok(Response::new(released_reply(answer, Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall))?))
    }

    /// The heads of up to 1024 databases, read from their directory head registers.
    async fn heads(&self, request: Request<proto::HeadsRequest>) -> Result<Response<proto::HeadsReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, CellCall::Heads)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        self.released(run(&admitted, verbs::heads(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// The seals of one database after a cut.
    async fn seals_after(&self, request: Request<proto::SealsAfterRequest>) -> Result<Response<proto::SealsAfterReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, CellCall::SealsAfter)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        self.released(run(&admitted, verbs::seals_after(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// One page of a database's authenticated restore chain.
    async fn restore_chain(&self, request: Request<proto::RestoreChainRequest>) -> Result<Response<proto::RestoreChainReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, CellCall::RestoreChain)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        self.released(run(&admitted, verbs::restore_chain(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// The opening of a fork's filter.
    async fn fork_filter_opening(&self, request: Request<proto::ForkFilterOpeningRequest>) -> Result<Response<proto::ForkFilterOpeningReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, CellCall::ForkFilterOpening)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        self.released(run(&admitted, verbs::fork_filter_opening(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// One page of the pool's armed row deadlines.
    async fn armed_deadlines(&self, request: Request<proto::ArmedDeadlinesRequest>) -> Result<Response<proto::ArmedDeadlinesReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, CellCall::ArmedDeadlines)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        self.released(run(&admitted, verbs::armed_deadlines(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// One page of the pool's fired, unclaimed row deadlines.
    async fn fired_deadlines(&self, request: Request<proto::FiredDeadlinesRequest>) -> Result<Response<proto::FiredDeadlinesReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, CellCall::FiredDeadlines)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        self.released(run(&admitted, verbs::fired_deadlines(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// One database's serving scope.
    async fn serving_scope(&self, request: Request<proto::ServingScopeRequest>) -> Result<Response<proto::ServingScopeReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, CellCall::ServingScope)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        self.released(run(&admitted, verbs::serving_scope(&backend, body, self.0.routes.recovery_coverage.as_deref()), RefusalEffect::NotApplied).await??)
    }

    /// Whether the writer that serves a database continues the one that the caller knew. The asked epoch is the question, so
    /// the read is bound to none.
    async fn writer_continuation(
        &self, request: Request<proto::WriterContinuationRequest>,
    ) -> Result<Response<proto::WriterContinuationReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, CellCall::WriterContinuation)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, None)?;
        self.released(run(&admitted, verbs::writer_continuation(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// What this pool states of how a database ended, under its own signature.
    async fn database_end(&self, request: Request<proto::DatabaseEndRequest>) -> Result<Response<proto::DatabaseEndReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, CellCall::DatabaseEnd)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, None)?;
        self.released(run(&admitted, verbs::database_end(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// Up to 1024 databases' serving scopes.
    async fn confirm_scopes(&self, request: Request<proto::ConfirmScopesRequest>) -> Result<Response<proto::ConfirmScopesReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, CellCall::ConfirmScopes)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        self.released(run(&admitted, verbs::confirm_scopes(&backend, body, self.0.routes.recovery_coverage.as_deref()), RefusalEffect::NotApplied).await??)
    }

    /// The principal a subscription's own capability chain admits, bound to the call's connection key and account.
    async fn subscription(
        &self, raw: &[u8], origin: RequestOrigin, admitted: &Principal,
    ) -> rtdb_value::error::Result<Arc<Principal>> {
        let chains = self.0.chains.as_ref().ok_or_else(rtdb_trust::trust_roots::unavailable)?;
        chains.subscription(raw, origin.proof, admitted, self.0.wall.now()).await
    }

    /// One watch session: database subscriptions, multiplexed by subscription id. Each subscription runs
    /// under the call's principal or, when it presents one, its own capability chain, and binds no writer epoch. The
    /// session's commands and replies are charged to its bounded watch memory.
    async fn watch_session(
        &self, request: Request<Streaming<proto::WatchSessionRequest>>,
    ) -> Result<Response<Replies<proto::WatchSessionReply>>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, CellCall::WatchSession)?;
        let route = Arc::clone(self.0.routes.heads.as_ref()
            .ok_or_else(|| unsupported_status("cell.watch", "The watch session is not served on this listener"))?);
        let memory = watch_memory(admitted.memory());
        let reply_memory = Arc::clone(&memory);
        let commands = request.into_inner().map(decode_watch_command);
        let (service, principal, origin) = (self.clone(), Arc::clone(admitted.principal()), admitted.origin());
        let mut replies = verbs::watch_session(commands, memory, move |request, memory| {
            open_watch_subscription(Arc::clone(&route), service.clone(), Arc::clone(&principal), origin.clone(), request, memory)
        });
        let (monotonic, wall) = (Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall));
        let replies: Replies<proto::WatchSessionReply> = Box::pin(async_stream::try_stream! {
            while let Some((id, frame)) = next(&admitted, &mut replies).await? {
                let reply = watch_reply(id, frame, Arc::clone(&monotonic), Arc::clone(&wall))?;
                let _charged = reply_memory.reserve(service_step::watch_reply_reserve_bytes(reply.encoded_len())).map_err(|_| status_from_refusal(
                    settled_refusal(watch_bytes_refusal()),
                    "Watch-session reply memory limit reached",
                ))?;
                yield reply;
            }
        });
        Ok(Response::new(replies))
    }

    lifecycle_read!(read_suspension, ReadSuspension, proto::ReadSuspensionRequest, proto::ReadSuspensionReply);
    lifecycle_read!(list_forks, ListForks, proto::ListForksRequest, proto::ListForksReply);
}

fn decode_watch_command(command: Result<proto::WatchSessionRequest, Status>) -> Result<(proto::WatchSessionRequest, usize), Status> {
    let command = command.map_err(|error| {
        if service_step::watch_command_is_too_large(error.code() == tonic::Code::OutOfRange) {
            verbs::watch_command_too_large()
        } else {
            status_from_external(error, RefusalEffect::NotApplied)
        }
    })?;
    let bytes = command.encoded_len();
    Ok((command, bytes))
}

async fn open_watch_subscription(
    route: Arc<NodeHeads>,
    service: CellService,
    principal: Arc<Principal>,
    origin: RequestOrigin,
    request: proto::SubscribeRequest,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<WatchSubscription, proto::refusal::Reason> {
    let chain = &request.capability_chain;
    let principal = if service_step::watch_uses_own_chain(chain.len()) {
        service.subscription(chain, origin, &principal).await
            .map_err(|error| watch_subscription_refusal(&error))?
    } else {
        principal
    };
    let backend = route.bind(principal, None);
    let database_id = request.database_id.clone();
    let events = backend.subscribe(request, memory).await.map_err(|error| watch_subscription_refusal(&error))?;
    Ok(WatchSubscription { database_id, events })
}

/// Each watch event is one independently released batch, even when it waited in a queue.
pub(crate) fn watch_reply(
    subscription_id: u64, frame: WatchFrame, monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>,
) -> Result<proto::WatchSessionReply, Status> {
    use proto::watch_session_reply::Outcome;
    let wire = |outcome| proto::WatchSessionReply { subscription_id, outcome: Some(outcome) };
    let _delivery = service_step::watch_frame_delivery(matches!(frame, WatchFrame::Event(..)));
    let (outcome, release) = match frame {
        WatchFrame::Subscribed => return Ok(wire(Outcome::Subscribed(proto::Empty {}))),
        WatchFrame::Unsubscribed => return Ok(wire(Outcome::Unsubscribed(proto::Empty {}))),
        WatchFrame::Refusal(reason) => return Ok(wire(Outcome::Refusal(reason))),
        WatchFrame::Event(event, release) => (Cleared::unerasable(Outcome::Event(event), NoErasable::Directory), release),
    };
    let (outcome, closure) = outcome.split();
    released_reply(UnaryAnswer::cleared(closure.over(wire(outcome)), release), monotonic, wall)
}

/// The answer to a path this service does not serve.
fn unimplemented() -> http::Response<Body> {
    unsupported_status("cell.method", "Unknown rtdb.cell.v1.Cell method").into_http()
}

rtdb_adapter_server::http_service!(CellService);

impl CellService {
    fn dispatch(&self, request: http::Request<Body>) -> rtdb_adapter_server::dispatch::HttpReply {
        if let Err(status) = require_known_features(request.headers()) {
            return Box::pin(async move { Ok(status.into_http()) });
        }
        let Some(call) = cell_call(request.uri().path()) else {
            return Box::pin(async move { Ok(unimplemented()) });
        };
        let service = self.clone();
        match call {
            CellCall::WatchSession => streaming_route!(
                streaming, request, move |request: Request<Streaming<proto::WatchSessionRequest>>| async move { service.watch_session(request).await },
                crate::protocol::decode::data::checked_codec(), Some(crate::protocol::watch::WATCH_FRAME_BYTES), Some(MAX_MESSAGE_BYTES)
            ),
            CellCall::Heads => unary_route!(service, request, heads, proto::HeadsRequest, proto::HeadsReply, crate::protocol::decode::data::checked_codec()),
            CellCall::SealsAfter => unary_route!(service, request, seals_after, proto::SealsAfterRequest, proto::SealsAfterReply, crate::protocol::decode::data::checked_codec()),
            CellCall::RestoreChain => unary_route!(service, request, restore_chain, proto::RestoreChainRequest, proto::RestoreChainReply, crate::protocol::decode::data::checked_codec()),
            CellCall::ForkFilterOpening => unary_route!(service, request, fork_filter_opening, proto::ForkFilterOpeningRequest, proto::ForkFilterOpeningReply, crate::protocol::decode::data::checked_codec()),
            CellCall::ArmedDeadlines => unary_route!(service, request, armed_deadlines, proto::ArmedDeadlinesRequest, proto::ArmedDeadlinesReply, crate::protocol::decode::data::checked_codec()),
            CellCall::FiredDeadlines => unary_route!(service, request, fired_deadlines, proto::FiredDeadlinesRequest, proto::FiredDeadlinesReply, crate::protocol::decode::data::checked_codec()),
            CellCall::ServingScope => unary_route!(service, request, serving_scope, proto::ServingScopeRequest, proto::ServingScopeReply, crate::protocol::decode::data::checked_codec()),
            CellCall::WriterContinuation => unary_route!(service, request, writer_continuation, proto::WriterContinuationRequest, proto::WriterContinuationReply, crate::protocol::decode::data::checked_codec()),
            CellCall::ConfirmScopes => unary_route!(service, request, confirm_scopes, proto::ConfirmScopesRequest, proto::ConfirmScopesReply, crate::protocol::decode::data::checked_codec()),
            CellCall::DatabaseEnd => unary_route!(service, request, database_end, proto::DatabaseEndRequest, proto::DatabaseEndReply, crate::protocol::decode::data::checked_codec()),
            CellCall::ReadSuspension => unary_route!(service, request, read_suspension, proto::ReadSuspensionRequest, proto::ReadSuspensionReply, crate::protocol::decode::data::checked_codec()),
            CellCall::ListForks => unary_route!(service, request, list_forks, proto::ListForksRequest, proto::ListForksReply, crate::protocol::decode::data::checked_codec()),
        }
    }
}

mod peer;
pub use peer::PeerDirectory;

#[cfg(test)]
mod tests {
    use super::*;

    const DIRECTORY: [&str; 10] = [
        cell_paths::HEADS, cell_paths::SEALS_AFTER, cell_paths::RESTORE_CHAIN, cell_paths::FORK_FILTER_OPENING,
        cell_paths::ARMED_DEADLINES, cell_paths::FIRED_DEADLINES, cell_paths::SERVING_SCOPE,
        cell_paths::CONFIRM_SCOPES, cell_paths::WRITER_CONTINUATION, cell_paths::DATABASE_END,
    ];
    const LIFECYCLE: [&str; 2] = [cell_paths::READ_SUSPENSION, cell_paths::LIST_FORKS];

    #[test]
    fn only_observations_and_watch_remain_on_cell() {
        assert_eq!(CELL_CALLS.len(), 13);
        assert_eq!(CellService::route(cell_paths::WATCH_SESSION), Some(Route::Watch));
        for removed in [
            "Create", "Drop", "Fork", "DiscardFork", "Attach", "Restore", "SealTerminal", "Suspend", "Resume",
            "GrantRoots", "RotateGrantRoot", "PoolWatch", "FeedPosition", "Route", "RouteChanges", "RouteSnapshot", "PoolEnvelope",
        ] {
            assert_eq!(CellService::route(&format!("/{}/{removed}", cell_paths::SERVICE)), None);
        }
        for path in DIRECTORY.into_iter().chain(LIFECYCLE) {
            assert_eq!(CellService::route(path), Some(Route::Ordinary), "{path}");
        }
        assert_eq!(CellService::route("/rtdb.cell.v1.Cell/Capabilities"), None);
        assert_eq!(CellService::route("/rtdb.cell.v1.Cell/NoSuchMethod"), None);
        assert_eq!(CellService::route("/rtdb.data.v1.Data/Read"), None);
    }

    #[tokio::test]
    async fn every_cell_call_that_requires_an_unknown_feature_is_refused_before_it_is_read() {
        use rtdb_adapter_api::requirement::REQUIRE_HEADER;

        let service = CellService::new(
            CellRoutes::default(), None, rtdb_effects::system::monotonic(), rtdb_effects::system::wall(),
        );
        let paths = [cell_paths::WATCH_SESSION];
        for path in DIRECTORY.into_iter().chain(LIFECYCLE).chain(paths) {
            let request = http::Request::post(path)
                .header(REQUIRE_HEADER, "typed.describe, typed.future")
                .body(Body::empty()).unwrap();
            let response = service.dispatch(request).await.unwrap();
            let status = Status::from_header_map(response.headers()).expect("a refused call has its status in the headers");
            assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{path}");
            let refusal = crate::protocol::status::decode_status_refusal(&status).unwrap();
            assert!(matches!(
                &refusal.reason,
                Some(proto::refusal::Reason::Unsupported(feature)) if feature.feature == "typed.future"
            ));
            assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
        }
    }

    #[tokio::test]
    async fn every_routed_cell_call_has_a_handler() {
        let service = CellService::new(
            CellRoutes::default(), None, rtdb_effects::system::monotonic(), rtdb_effects::system::wall(),
        );
        let paths = [cell_paths::WATCH_SESSION];
        for path in DIRECTORY.into_iter().chain(LIFECYCLE).chain(paths) {
            let response = service.dispatch(http::Request::post(path).body(Body::empty()).unwrap()).await.unwrap();
            let status = Status::from_header_map(response.headers()).expect("a call without an admission is refused in the headers");
            assert_ne!(status.code(), tonic::Code::Unimplemented, "{path}");
        }
    }

    #[test]
    fn an_unknown_cell_method_is_unimplemented_with_a_typed_refusal() {
        let response = unimplemented();
        let code = response.headers().get("grpc-status").expect("grpc-status");
        assert_eq!(code, (tonic::Code::Unimplemented as i32).to_string().as_str());
        assert!(response.headers().contains_key("grpc-status-details-bin"), "the refusal rides in the status details");
    }

    #[test]
    fn a_mutating_lifecycle_action_cancelled_after_dispatch_may_have_applied() {
        use crate::protocol::status::lost_effect;

        for verb in [Verb::ApplyAssignment, Verb::Create, Verb::Drop, Verb::Fork, Verb::DiscardFork, Verb::Attach, Verb::Restore,
            Verb::SealTerminal, Verb::Suspend, Verb::Resume, Verb::RotateGrantRoot] {
            assert_eq!(lost_effect(verb), RefusalEffect::MayHaveApplied, "{verb:?}");
        }
        for verb in [Verb::ReadSuspension, Verb::ListForks] {
            assert_eq!(lost_effect(verb), RefusalEffect::NotApplied, "{verb:?}");
        }
    }
}
