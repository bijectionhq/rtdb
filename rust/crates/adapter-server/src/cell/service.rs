//! The passive tonic gRPC service `rtdb.cell.v1.Cell` (Pass N §3.3): the cell's lifecycle actions, its directory
//! reads (heads, seals after a cut, restore chains, fork-filter openings, grant roots, the pool feed's position, poll
//! and head replay, serving scopes) and the watch session that carries database subscriptions and the pool feed,
//! served on the pool's one HTTP/2 listener behind the shared admission ([`rtdb_grpc::admission`]).
//!
//! Each RPC decodes its typed request, binds the cell route it drives to the admitted principal (and, for a directory
//! read, the request's `writer_epoch`), and answers through the transport-free verbs ([`crate::verbs`]). A
//! directory read goes directly to its evidence route and wakes no database.

use crate::protocol::charge;
use crate::dispatch::{streaming_route, unary_route};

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
use logkeeper_contract::effects::{Monotonic, WallClock};
use rtdb_auth::chain::ChainAdmission;
use rtdb_grpc::{
    admission::{Admitted, AdmittedRoutes, PublicCall, Route},
    origin::RequestOrigin,
};
use rtdb_value::ending::{Stop, WriteState};
use tonic::{
    Request, Response, Status, Streaming,
    body::Body,
    server::NamedService,
};

use crate::verbs::{self, WatchFrame, WatchRequest, WatchSubscription};
use crate::protocol::release::{UnaryAnswer, released_reply};
use crate::protocol::{
    RefusalEffect, Verb, anomaly_refusal, proto, requirement::require_known_features,
    status::{
        RefusalVerbExt, WriteRefused, WriteStatus, cancelled_status, forbidden_status, settled_refusal, status_from_anomaly, status_from_external, status_from_refusal,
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
/// The largest request of a call without a credential that names at most one pool.
pub(crate) const MAX_PUBLIC_REQUEST_BYTES: usize = 1024;

type Replies<T> = BoxStream<'static, Result<T, Status>>;

/// The cell routes one node serves; an absent route's calls are refused `Unsupported`.
#[derive(Clone, Default)]
pub struct CellRoutes {
    /// Database lifecycle actions under the admitted assignment grant.
    pub lifecycle: Option<Arc<PoolLifecycle>>,
    /// The directory reads and the watch session.
    pub heads: Option<Arc<NodeHeads>>,
    /// Cell-scoped lifecycle transitions forwarded to the control desk.
    pub control_lifecycle: Option<Arc<rtdb_cell::peer::control_client::ControlLifecycleClient>>,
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
    (cell_paths::ROTATE_GRANT_ROOT, CellCall::RotateGrantRoot),
    (cell_paths::FEED_POSITION, CellCall::FeedPosition),
    (cell_paths::POOL_WATCH, CellCall::PoolWatch),
    (cell_paths::POOL_HEAD_REPLAY, CellCall::PoolHeadReplay),
    (cell_paths::ARMED_DEADLINES, CellCall::ArmedDeadlines),
    (cell_paths::PENDING_OWNER_COUNTER_WAKES, CellCall::PendingOwnerCounterWakes),
    (cell_paths::FIRED_DEADLINES, CellCall::FiredDeadlines),
    (cell_paths::SERVING_SCOPE, CellCall::ServingScope),
    (cell_paths::WRITER_CONTINUATION, CellCall::WriterContinuation),
    (cell_paths::ROUTE, CellCall::Route),
    (cell_paths::DATABASE_END, CellCall::DatabaseEnd),
    (cell_paths::FORK_ATTACHABLE, CellCall::ForkAttachable),
    (cell_paths::ROUTE_CHANGES, CellCall::RouteChanges),
    (cell_paths::ROUTE_SNAPSHOT, CellCall::RouteSnapshot),
    (cell_paths::POOL_ENVELOPE, CellCall::PoolEnvelope),
    (cell_paths::CONFIRM_SCOPES, CellCall::ConfirmScopes),
    (cell_paths::CREATE, CellCall::Create),
    (cell_paths::DROP, CellCall::Drop),
    (cell_paths::FORK, CellCall::Fork),
    (cell_paths::DISCARD_FORK, CellCall::DiscardFork),
    (cell_paths::ATTACH, CellCall::Attach),
    (cell_paths::RESTORE, CellCall::Restore),
    (cell_paths::SEAL_TERMINAL, CellCall::SealTerminal),
    (cell_paths::SUSPEND, CellCall::Suspend),
    (cell_paths::READ_SUSPENSION, CellCall::ReadSuspension),
    (cell_paths::LIST_FORKS, CellCall::ListForks),
    (cell_paths::RESUME, CellCall::Resume),
    (cell_paths::READ_LOSS_HOLDS, CellCall::ReadLossHolds),
    (cell_paths::DECIDE_LOSS_HOLDS, CellCall::DecideLossHolds),
];

const CELL_CALL_ORDINALS: &[(CellCall, u8)] = &[
    (CellCall::WatchSession, 0),
    (CellCall::GrantRoots, 1),
    (CellCall::RotateGrantRoot, 2),
    (CellCall::Heads, 3),
    (CellCall::SealsAfter, 4),
    (CellCall::RestoreChain, 5),
    (CellCall::ForkFilterOpening, 6),
    (CellCall::FeedPosition, 7),
    (CellCall::PoolWatch, 8),
    (CellCall::PoolHeadReplay, 9),
    (CellCall::ArmedDeadlines, 10),
    (CellCall::PendingOwnerCounterWakes, 11),
    (CellCall::FiredDeadlines, 12),
    (CellCall::ServingScope, 13),
    (CellCall::WriterContinuation, 14),
    (CellCall::ConfirmScopes, 15),
    (CellCall::Route, 16),
    (CellCall::DatabaseEnd, 17),
    (CellCall::ForkAttachable, 18),
    (CellCall::RouteChanges, 19),
    (CellCall::RouteSnapshot, 20),
    (CellCall::PoolEnvelope, 21),
    (CellCall::Create, 22),
    (CellCall::Drop, 23),
    (CellCall::Fork, 24),
    (CellCall::DiscardFork, 25),
    (CellCall::Attach, 26),
    (CellCall::Restore, 27),
    (CellCall::SealTerminal, 28),
    (CellCall::Suspend, 29),
    (CellCall::ReadSuspension, 30),
    (CellCall::ListForks, 31),
    (CellCall::Resume, 32),
    (CellCall::ReadLossHolds, 33),
    (CellCall::DecideLossHolds, 34),
];

fn lookup_cell_call(path: &str) -> Option<CellCall> {
    CELL_CALLS.iter().find_map(|&(known, call)| (known == path).then_some(call))
}

fn cell_call_ordinal(call: CellCall) -> u8 {
    match CELL_CALL_ORDINALS.iter().find(|&&(known, _)| known == call) {
        Some(&(_, ordinal)) => ordinal,
        None => 34,
    }
}

/// The call that a gRPC path names.
fn cell_call(path: &str) -> Option<CellCall> {
    Some(match path {
        cell_paths::GRANT_ROOTS => CellCall::GrantRoots,
        _ => return lookup_cell_call(path),
    })
}

impl AdmittedRoutes for CellService {
    fn route(path: &str) -> Option<Route> {
        Some(match carriage(cell_call(path)?) {
            Carriage::Watch => Route::Watch,
            Carriage::Public => Route::Public,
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

macro_rules! lifecycle {
    ($(#[$doc:meta])* $name:ident, $verb:ident, $request:ty, $reply:ty $(, $part:ident)?) => {
        $(#[$doc])*
        async fn $name(&self, request: Request<$request>) -> Result<Response<$reply>, WriteStatus> {
            let before = |status| WriteStatus::before(Verb::$verb, status);
            let admitted = Admitted::of(&request).map_err(before)?;
            let body = request.into_inner();
            let _charged = charge(admitted.memory(), body.encoded_len(), 32).map_err(before)?;
            let backend = self.lifecycle(&admitted).map_err(before)?;
            $(let backend = backend.$part();)?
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

    /// The pool feed's current position over the requested intervals.
    async fn feed_position(&self, request: Request<proto::FeedPositionRequest>) -> Result<Response<proto::FeedPositionReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, CellCall::FeedPosition)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        self.released(run(&admitted, verbs::feed_position(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// One poll of the pool feed.
    async fn pool_watch(&self, request: Request<proto::PoolWatchRequest>) -> Result<Response<proto::PoolWatchReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, CellCall::PoolWatch)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        self.released(run(&admitted, verbs::pool_watch(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// One page of a replay of the pool's retained head transitions.
    async fn pool_head_replay(&self, request: Request<proto::PoolHeadReplayRequest>) -> Result<Response<proto::PoolHeadReplayReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, CellCall::PoolHeadReplay)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        self.released(run(&admitted, verbs::pool_head_replay(&backend, body), RefusalEffect::NotApplied).await??)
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

    async fn pending_owner_counter_wakes(
        &self, request: Request<proto::PendingOwnerCounterWakesRequest>,
    ) -> Result<Response<proto::PendingOwnerCounterWakesPage>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, CellCall::PendingOwnerCounterWakes)?;
        let body = request.into_inner();
        if !service_step::owner_counter_wakes_valid(
            body.writer_epoch,
            body.continuation.len(),
            rtdb_database::read_tokens::MAX_OWNER_COUNTER_CURSOR_BYTES,
        ) {
            return Err(rtdb_adapter_api::status::invalid_request_status("Invalid owner counter wake scope or cursor"));
        }
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, None)?;
        let (page, release) = run(&admitted, backend.pending_owner_counter_wakes(body), RefusalEffect::NotApplied).await?
            .map_err(|reason| status_from_refusal(settled_refusal(reason),
                "Owner counter wake recovery refused"))?;
        self.released(UnaryAnswer::cleared(Cleared::unerasable(page, NoErasable::OwnerCounters), release))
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

    /// Where one database lives: its pool and route generation, from the cell's route register.
    async fn database_route(&self, request: Request<proto::RouteRequest>) -> Result<Response<proto::RouteReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, CellCall::Route)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, None)?;
        self.released(run(&admitted, verbs::database_route(&backend, body), RefusalEffect::NotApplied).await??)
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

    /// Whether a reserved fork can still be attached. It changes nothing.
    async fn fork_attachable(&self, request: Request<proto::ForkAttachableRequest>) -> Result<Response<proto::ForkAttachableReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, CellCall::ForkAttachable)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, None)?;
        self.released(run(&admitted, verbs::fork_attachable(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// The serving pool's limits and headroom, under any capability of the cell; bound to no writer epoch.
    async fn pool_envelope(&self, request: Request<proto::PoolEnvelopeRequest>) -> Result<Response<proto::PoolEnvelopeReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, CellCall::PoolEnvelope)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, None)?;
        Ok(Response::new(run(&admitted, verbs::pool_envelope(&backend, body), RefusalEffect::NotApplied).await??))
    }

    /// One pool's route changes after an exclusive pool-local cursor, under Read on the cell.
    async fn route_changes(&self, request: Request<proto::RouteChangesRequest>) -> Result<Response<proto::RouteChangesReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, CellCall::RouteChanges)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, None)?;
        self.released(run(&admitted, verbs::route_changes(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// One page of routes in the selected pool, under Read on the cell.
    async fn route_snapshot(&self, request: Request<proto::RouteSnapshotRequest>) -> Result<Response<proto::RouteSnapshotReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, CellCall::RouteSnapshot)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, None)?;
        self.released(run(&admitted, verbs::route_snapshot(&backend, body), RefusalEffect::NotApplied).await??)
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

    /// The node's public root set, for any client of the listener: public verification material, admitted on the
    /// public route with no credential read, and bound to no writer epoch.
    async fn grant_roots(&self, request: Request<proto::GrantRootsRequest>) -> Result<Response<proto::GrantRootsReply>, Status> {
        let call = PublicCall::of(&request)?;
        let body = request.into_inner();
        let _charged = charge(call.memory(), body.encoded_len(), 32)?;
        let heads = self.0.routes.heads.as_ref()
            .ok_or_else(|| unsupported_status("cell.directory", "Cell directory reads are not served on this listener"))?;
        Ok(Response::new(verbs::grant_roots(heads, &body)?))
    }

    /// The request's own signatures authorize the rotation at the control desk.
    async fn rotate_grant_root(&self, request: Request<proto::RotateGrantRootRequest>) -> Result<Response<proto::RotateGrantRootReply>, WriteStatus> {
        use proto::{refusal::{Reason, Unsupported}, rotate_grant_root_reply::Outcome};

        let before = |status| WriteStatus::before(Verb::RotateGrantRoot, status);
        let call = PublicCall::of(&request).map_err(before)?;
        let body = request.into_inner();
        let _charged = charge(call.memory(), body.encoded_len(), 32).map_err(before)?;
        let mut handed_off = false;
        let result = async {
            let rotation = parse_rotation(body)?;
            let desk = self.0.routes.control_lifecycle.as_ref().ok_or_else(|| WriteRefused::settled(Reason::Unsupported(Unsupported {
                feature: "RotateGrantRoot".into(),
            })))?;
            handed_off = true;
            let version = desk.rotate_grant_root(rotation).await.map_err(|error| rotation_desk_refusal(&error))?;
            Ok(proto::GrantRootRotated { set_version: version, root_version: version })
        };
        let outcome = match call.cancellation().run_until_cancelled(result).await {
            Some(Ok(rotated)) => Outcome::Rotated(rotated),
            Some(Err(refused)) => Outcome::Refusal(proto::Refusal::for_write(Verb::RotateGrantRoot, refused)),
            None => match service_step::rotation_cancel_outcome(handed_off) {
                service_step::RotationCancelOutcome::LostAfterHandoff => return Err(WriteStatus::lost(Verb::RotateGrantRoot)),
                service_step::RotationCancelOutcome::CancelledBeforeHandoff => return Err(before(cancelled_status(RefusalEffect::NotApplied))),
            },
        };
        Ok(Response::new(proto::RotateGrantRootReply { outcome: Some(outcome) }))
    }

    /// The principal a subscription's own capability chain admits, bound to the call's connection key and account.
    async fn subscription(
        &self, raw: &[u8], origin: RequestOrigin, admitted: &Principal,
    ) -> rtdb_value::error::Result<Arc<Principal>> {
        let chains = self.0.chains.as_ref().ok_or_else(rtdb_trust::trust_roots::unavailable)?;
        chains.subscription(raw, origin.proof, admitted, self.0.wall.now()).await
    }

    /// One watch session: database and pool-feed subscriptions, multiplexed by subscription id. Each subscription runs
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

    lifecycle!(create, Create, proto::CreateRequest, proto::CreateReply);
    lifecycle!(drop_database, Drop, proto::DropRequest, proto::DropReply);
    lifecycle!(fork, Fork, proto::ForkRequest, proto::ForkReply);
    lifecycle!(discard_fork, DiscardFork, proto::ForkRequest, proto::ForkDiscardReply);
    lifecycle!(attach, Attach, proto::AttachRequest, proto::AttachReply);
    lifecycle!(restore, Restore, proto::RestoreRequest, proto::RestoreReply);
    lifecycle!(seal_terminal, SealTerminal, proto::SealTerminalRequest, proto::SealTerminalReply);
    lifecycle!(suspend, Suspend, proto::SuspendRequest, proto::SuspendReply);
    lifecycle!(read_suspension, ReadSuspension, proto::ReadSuspensionRequest, proto::ReadSuspensionReply, reads);
    lifecycle!(list_forks, ListForks, proto::ListForksRequest, proto::ListForksReply, reads);
    lifecycle!(resume, Resume, proto::ResumeRequest, proto::ResumeReply);
    lifecycle!(read_loss_holds, ReadLossHolds, proto::ReadLossHoldsRequest, proto::LossHoldsReply, reads);
    lifecycle!(decide_loss_holds, DecideLossHolds, proto::DecideLossHoldsRequest, proto::LossHoldsReply);
}

fn parse_rotation(body: proto::RotateGrantRootRequest) -> Result<rtdb_trust::rotation::Rotation, WriteRefused> {
    use proto::refusal::Reason;
    use rtdb_domain::names::RootId;
    use rtdb_trust::rotation::Rotation;

    let invalid = || WriteRefused::settled(Reason::InvalidRequest(Default::default()));
    let root_id = RootId::try_from(body.root_id).map_err(|_| invalid())?;
    if !service_step::rotation_from_version_valid(body.from_version) {
        return Err(invalid());
    }
    Ok(Rotation {
        root_id,
        from_version: body.from_version,
        ceiling: serde_json::from_slice(&body.maximum_scope).map_err(|_| invalid())?,
        rule: serde_json::from_slice(&body.next_rule).map_err(|_| invalid())?,
        signatures: body.signatures.into_iter().map(|signature| signature.to_vec()).collect(),
    })
}

fn rotation_desk_refusal(error: &rtdb_value::error::Anomaly) -> WriteRefused {
    use proto::{Empty, refusal::Reason};
    let mapped = anomaly_refusal(error);
    let reason = if service_step::rotation_error_falls_back_unavailable(mapped.is_some()) {
        Reason::Unavailable(Empty {})
    } else {
        match mapped {
            Some(reason) => reason,
            None => Reason::Unavailable(Empty {}),
        }
    };
    WriteRefused::of(reason, error)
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
    request: WatchRequest,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<WatchSubscription, proto::refusal::Reason> {
    let chain = request.capability_chain();
    let principal = if service_step::watch_uses_own_chain(chain.len()) {
        service.subscription(chain, origin, &principal).await
            .map_err(|error| watch_subscription_refusal(&error))?
    } else {
        principal
    };
    let backend = route.bind(principal, None);
    match request {
        WatchRequest::Database(request) => {
            let database_id = request.database_id.clone();
            let events = backend.subscribe(request, memory).await
                .map_err(|error| watch_subscription_refusal(&error))?;
            Ok(WatchSubscription::Database { database_id, events })
        }
        WatchRequest::PoolFeed { selection, .. } => {
            backend.subscribe_feed(selection, memory).await.map(WatchSubscription::PoolFeed)
        }
    }
}

/// Each watch event or pool page is one independently released batch, even when it waited in a queue.
pub(crate) fn watch_reply(
    subscription_id: u64, frame: WatchFrame, monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>,
) -> Result<proto::WatchSessionReply, Status> {
    use proto::watch_session_reply::Outcome;
    let wire = |outcome| proto::WatchSessionReply { subscription_id, outcome: Some(outcome) };
    let _delivery = service_step::watch_frame_delivery(matches!(frame, WatchFrame::Event(..) | WatchFrame::Page(..)));
    let (outcome, release) = match frame {
        WatchFrame::Subscribed => return Ok(wire(Outcome::Subscribed(proto::Empty {}))),
        WatchFrame::Unsubscribed => return Ok(wire(Outcome::Unsubscribed(proto::Empty {}))),
        WatchFrame::Refusal(reason) => return Ok(wire(Outcome::Refusal(reason))),
        WatchFrame::PoolRefusal(reason) => return Ok(wire(Outcome::PoolFeed(verbs::pool_watch_reply(Err(reason))))),
        WatchFrame::Event(event, release) => (Cleared::unerasable(Outcome::Event(event), NoErasable::Directory), release),
        WatchFrame::Page(page, release) => {
            let (page, closure) = page.split();
            (closure.over(Outcome::PoolFeed(verbs::pool_watch_reply(Ok(page)))), release)
        }
    };
    let (outcome, closure) = outcome.split();
    released_reply(UnaryAnswer::cleared(closure.over(wire(outcome)), release), monotonic, wall)
}

/// The answer to a path this service does not serve.
fn unimplemented() -> http::Response<Body> {
    unsupported_status("cell.method", "Unknown rtdb.cell.v1.Cell method").into_http()
}

crate::dispatch::http_service!(CellService);

impl CellService {
    fn dispatch(&self, request: http::Request<Body>) -> crate::dispatch::HttpReply {
        if let Err(status) = require_known_features(request.headers()) {
            return Box::pin(async move { Ok(status.into_http()) });
        }
        let Some(call) = cell_call(request.uri().path()) else {
            return Box::pin(async move { Ok(unimplemented()) });
        };
        let service = self.clone();
        match service_step::call_dispatch_group(cell_call_ordinal(call)) {
            service_step::CellDispatchGroup::PublicAndWatch => dispatch_public_and_watch(service, call, request),
            service_step::CellDispatchGroup::DirectoryCore => dispatch_directory_core(service, call, request),
            service_step::CellDispatchGroup::DirectoryControl => dispatch_directory_control(service, call, request),
            service_step::CellDispatchGroup::DirectoryRouting => dispatch_directory_routing(service, call, request),
            service_step::CellDispatchGroup::LifecycleCore => dispatch_lifecycle_core(service, call, request),
            service_step::CellDispatchGroup::LifecycleControl => dispatch_lifecycle_control(service, call, request),
        }
    }
}

fn dispatch_public_and_watch(service: CellService, call: CellCall, request: http::Request<Body>) -> crate::dispatch::HttpReply {
    match call {
        CellCall::WatchSession => streaming_route!(
            streaming, request, move |request: Request<Streaming<proto::WatchSessionRequest>>| async move { service.watch_session(request).await },
            crate::protocol::decode::data::CheckedRequestCodec::default(), Some(crate::protocol::watch::MAX_WATCH_COMMAND_BYTES), Some(MAX_MESSAGE_BYTES)
        ),
        CellCall::GrantRoots => unary_route!(service, request, grant_roots, proto::GrantRootsRequest, proto::GrantRootsReply,
            crate::protocol::decode::data::CheckedRequestCodec::default(), Some(MAX_PUBLIC_REQUEST_BYTES), Some(MAX_MESSAGE_BYTES)),
        CellCall::RotateGrantRoot => unary_route!(service, request, rotate_grant_root, proto::RotateGrantRootRequest, proto::RotateGrantRootReply,
            crate::protocol::decode::data::CheckedRequestCodec::default(), Some(rtdb_trust::rotation::Rotation::MAX_REQUEST_BYTES), Some(MAX_MESSAGE_BYTES)),
        _ => Box::pin(async move { Ok(unimplemented()) }),
    }
}

fn dispatch_directory_core(service: CellService, call: CellCall, request: http::Request<Body>) -> crate::dispatch::HttpReply {
    match call {
        CellCall::Heads => unary_route!(service, request, heads, proto::HeadsRequest, proto::HeadsReply),
        CellCall::SealsAfter => unary_route!(service, request, seals_after, proto::SealsAfterRequest, proto::SealsAfterReply),
        CellCall::RestoreChain => unary_route!(service, request, restore_chain, proto::RestoreChainRequest, proto::RestoreChainReply),
        CellCall::ForkFilterOpening => unary_route!(service, request, fork_filter_opening, proto::ForkFilterOpeningRequest, proto::ForkFilterOpeningReply),
        CellCall::FeedPosition => unary_route!(service, request, feed_position, proto::FeedPositionRequest, proto::FeedPositionReply),
        CellCall::PoolWatch => unary_route!(service, request, pool_watch, proto::PoolWatchRequest, proto::PoolWatchReply),
        CellCall::PoolHeadReplay => unary_route!(service, request, pool_head_replay, proto::PoolHeadReplayRequest, proto::PoolHeadReplayReply),
        _ => Box::pin(async move { Ok(unimplemented()) }),
    }
}

fn dispatch_directory_control(service: CellService, call: CellCall, request: http::Request<Body>) -> crate::dispatch::HttpReply {
    match call {
        CellCall::ArmedDeadlines => unary_route!(service, request, armed_deadlines, proto::ArmedDeadlinesRequest, proto::ArmedDeadlinesReply),
        CellCall::PendingOwnerCounterWakes => unary_route!(service, request, pending_owner_counter_wakes, proto::PendingOwnerCounterWakesRequest, proto::PendingOwnerCounterWakesPage),
        CellCall::FiredDeadlines => unary_route!(service, request, fired_deadlines, proto::FiredDeadlinesRequest, proto::FiredDeadlinesReply),
        CellCall::ServingScope => unary_route!(service, request, serving_scope, proto::ServingScopeRequest, proto::ServingScopeReply),
        CellCall::WriterContinuation => unary_route!(service, request, writer_continuation, proto::WriterContinuationRequest, proto::WriterContinuationReply),
        CellCall::ConfirmScopes => unary_route!(service, request, confirm_scopes, proto::ConfirmScopesRequest, proto::ConfirmScopesReply),
        _ => Box::pin(async move { Ok(unimplemented()) }),
    }
}

fn dispatch_directory_routing(service: CellService, call: CellCall, request: http::Request<Body>) -> crate::dispatch::HttpReply {
    match call {
        CellCall::Route => unary_route!(service, request, database_route, proto::RouteRequest, proto::RouteReply),
        CellCall::DatabaseEnd => unary_route!(service, request, database_end, proto::DatabaseEndRequest, proto::DatabaseEndReply),
        CellCall::ForkAttachable => unary_route!(service, request, fork_attachable, proto::ForkAttachableRequest, proto::ForkAttachableReply),
        CellCall::RouteChanges => unary_route!(service, request, route_changes, proto::RouteChangesRequest, proto::RouteChangesReply),
        CellCall::RouteSnapshot => unary_route!(service, request, route_snapshot, proto::RouteSnapshotRequest, proto::RouteSnapshotReply),
        CellCall::PoolEnvelope => unary_route!(service, request, pool_envelope, proto::PoolEnvelopeRequest, proto::PoolEnvelopeReply),
        _ => Box::pin(async move { Ok(unimplemented()) }),
    }
}

fn dispatch_lifecycle_core(service: CellService, call: CellCall, request: http::Request<Body>) -> crate::dispatch::HttpReply {
    match call {
        CellCall::Create => unary_route!(service, request, create, proto::CreateRequest, proto::CreateReply, crate::protocol::decode::data::CheckedRequestCodec::default()),
        CellCall::Drop => unary_route!(service, request, drop_database, proto::DropRequest, proto::DropReply),
        CellCall::Fork => unary_route!(service, request, fork, proto::ForkRequest, proto::ForkReply, crate::protocol::decode::data::CheckedRequestCodec::default()),
        CellCall::DiscardFork => unary_route!(service, request, discard_fork, proto::ForkRequest, proto::ForkDiscardReply, crate::protocol::decode::data::CheckedRequestCodec::default()),
        CellCall::Attach => unary_route!(service, request, attach, proto::AttachRequest, proto::AttachReply),
        CellCall::Restore => unary_route!(service, request, restore, proto::RestoreRequest, proto::RestoreReply, crate::protocol::decode::data::CheckedRequestCodec::default()),
        CellCall::SealTerminal => unary_route!(service, request, seal_terminal, proto::SealTerminalRequest, proto::SealTerminalReply),
        _ => Box::pin(async move { Ok(unimplemented()) }),
    }
}

fn dispatch_lifecycle_control(service: CellService, call: CellCall, request: http::Request<Body>) -> crate::dispatch::HttpReply {
    match call {
        CellCall::Suspend => unary_route!(service, request, suspend, proto::SuspendRequest, proto::SuspendReply),
        CellCall::ReadSuspension => unary_route!(service, request, read_suspension, proto::ReadSuspensionRequest, proto::ReadSuspensionReply),
        CellCall::ListForks => unary_route!(service, request, list_forks, proto::ListForksRequest, proto::ListForksReply),
        CellCall::Resume => unary_route!(service, request, resume, proto::ResumeRequest, proto::ResumeReply),
        CellCall::ReadLossHolds => unary_route!(service, request, read_loss_holds, proto::ReadLossHoldsRequest, proto::LossHoldsReply),
        CellCall::DecideLossHolds => unary_route!(service, request, decide_loss_holds, proto::DecideLossHoldsRequest, proto::LossHoldsReply),
        _ => Box::pin(async move { Ok(unimplemented()) }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DIRECTORY: [&str; 19] = [
        cell_paths::HEADS, cell_paths::SEALS_AFTER, cell_paths::RESTORE_CHAIN, cell_paths::FORK_FILTER_OPENING,
        cell_paths::FEED_POSITION, cell_paths::POOL_WATCH, cell_paths::POOL_HEAD_REPLAY,
        cell_paths::ARMED_DEADLINES, cell_paths::PENDING_OWNER_COUNTER_WAKES, cell_paths::FIRED_DEADLINES, cell_paths::SERVING_SCOPE, cell_paths::ROUTE,
        cell_paths::ROUTE_CHANGES, cell_paths::ROUTE_SNAPSHOT, cell_paths::POOL_ENVELOPE,
        cell_paths::CONFIRM_SCOPES, cell_paths::WRITER_CONTINUATION, cell_paths::DATABASE_END,
        cell_paths::FORK_ATTACHABLE,
    ];
    const LIFECYCLE: [&str; 13] = [
        cell_paths::CREATE, cell_paths::DROP, cell_paths::FORK, cell_paths::DISCARD_FORK, cell_paths::ATTACH,
        cell_paths::RESTORE, cell_paths::SEAL_TERMINAL, cell_paths::SUSPEND, cell_paths::READ_SUSPENSION,
        cell_paths::LIST_FORKS, cell_paths::RESUME,
        cell_paths::READ_LOSS_HOLDS, cell_paths::DECIDE_LOSS_HOLDS,
    ];

    #[test]
    fn the_watch_session_admits_as_a_watch_call_the_root_set_as_a_public_one_and_every_other_cell_rpc_as_an_ordinary_call() {
        assert_eq!(CellService::route(cell_paths::WATCH_SESSION), Some(Route::Watch));
        assert_eq!(CellService::route(cell_paths::GRANT_ROOTS), Some(Route::Public));
        assert_eq!(CellService::route(cell_paths::ROTATE_GRANT_ROOT), Some(Route::Public));
        for path in DIRECTORY.into_iter().chain(LIFECYCLE) {
            assert_eq!(CellService::route(path), Some(Route::Ordinary), "{path}");
        }
        assert_eq!(CellService::route("/rtdb.cell.v1.Cell/Capabilities"), None);
        assert_eq!(CellService::route("/rtdb.cell.v1.Cell/NoSuchMethod"), None);
        assert_eq!(CellService::route("/rtdb.data.v1.Data/Read"), None);
    }

    #[tokio::test]
    async fn every_cell_call_that_requires_a_served_revision_or_an_unknown_feature_is_refused_before_it_is_read() {
        use rtdb_adapter_api::requirement::{REQUIRE_HEADER, SERVED_REVISION_FEATURE, ServedRevisions};

        let service = CellService::new(
            CellRoutes::default(), None, rtdb_effects::system::monotonic(), rtdb_effects::system::wall(),
        );
        let accepted = ServedRevisions::new(["a".repeat(40)]).unwrap().to_string();
        let paths = [cell_paths::WATCH_SESSION, cell_paths::GRANT_ROOTS, cell_paths::ROTATE_GRANT_ROOT];
        let required = [(accepted.as_str(), SERVED_REVISION_FEATURE), ("typed.future", "typed.future")];
        for (path, (name, refused)) in DIRECTORY.into_iter().chain(LIFECYCLE).chain(paths)
            .flat_map(|path| required.map(|required| (path, required)))
        {
            let request = http::Request::post(path)
                .header(REQUIRE_HEADER, format!("typed.describe, {name}"))
                .body(Body::empty()).unwrap();
            let response = service.dispatch(request).await.unwrap();
            let status = Status::from_header_map(response.headers()).expect("a refused call has its status in the headers");
            assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{path}");
            let refusal = crate::protocol::status::decode_status_refusal(&status).unwrap();
            assert!(matches!(
                &refusal.reason,
                Some(proto::refusal::Reason::Unsupported(feature)) if feature.feature == refused
            ));
            assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
        }
    }

    #[tokio::test]
    async fn every_routed_cell_call_has_a_handler() {
        let service = CellService::new(
            CellRoutes::default(), None, rtdb_effects::system::monotonic(), rtdb_effects::system::wall(),
        );
        let paths = [cell_paths::WATCH_SESSION, cell_paths::GRANT_ROOTS, cell_paths::ROTATE_GRANT_ROOT];
        for path in DIRECTORY.into_iter().chain(LIFECYCLE).chain(paths) {
            let response = service.dispatch(http::Request::post(path).body(Body::empty()).unwrap()).await.unwrap();
            let status = Status::from_header_map(response.headers()).expect("a call without an admission is refused in the headers");
            assert_ne!(status.code(), tonic::Code::Unimplemented, "{path}");
        }
    }

    #[tokio::test]
    async fn a_call_without_a_credential_is_refused_by_the_length_that_it_declares() {
        let service = CellService::new(
            CellRoutes::default(), None, rtdb_effects::system::monotonic(), rtdb_effects::system::wall(),
        );
        for (path, most) in [
            (cell_paths::GRANT_ROOTS, MAX_PUBLIC_REQUEST_BYTES),
            (cell_paths::ROTATE_GRANT_ROOT, rtdb_trust::rotation::Rotation::MAX_REQUEST_BYTES),
        ] {
            for (declared, refused) in [(most, false), (most + 1, true)] {
                let mut frame = vec![0];
                frame.extend((declared as u32).to_be_bytes());
                let body = Body::new(String::from_utf8(frame).unwrap());
                let response = service.dispatch(http::Request::post(path).body(body).unwrap()).await.unwrap();
                let status = Status::from_header_map(response.headers()).expect("a refused call has its status in the headers");
                assert_eq!(status.code() == tonic::Code::OutOfRange, refused, "{path} {declared}");
            }
        }
    }

    #[test]
    fn the_largest_rotation_fits_its_request() {
        let request = proto::RotateGrantRootRequest {
            root_id: "r".repeat(128), from_version: u64::MAX,
            next_rule: vec![b' '; 4 * 16 * 1024].into(), maximum_scope: vec![b' '; 4 * 16 * 1024].into(),
            signatures: vec![vec![1; rtdb_trust::rotation::Rotation::MAX_SIGNATURE_BYTES].into(); rtdb_trust::capability::MAX_KEYS],
        };
        assert!(request.encoded_len() <= rtdb_trust::rotation::Rotation::MAX_REQUEST_BYTES);
    }

    #[test]
    fn an_unknown_cell_method_is_unimplemented_with_a_typed_refusal() {
        let response = unimplemented();
        let code = response.headers().get("grpc-status").expect("grpc-status");
        assert_eq!(code, (tonic::Code::Unimplemented as i32).to_string().as_str());
        assert!(response.headers().contains_key("grpc-status-details-bin"), "the refusal rides in the status details");
    }

    #[test]
    fn an_order_refused_before_its_handler_leaves_an_earlier_attempt_open() {
        use crate::protocol::status::decode_status_refusal;
        use proto::refusal::Effect;

        let refused = |path: &str, status: Status| decode_status_refusal(&CellService::refusal(path, status)).unwrap();
        for path in [
            cell_paths::CREATE, cell_paths::ATTACH, cell_paths::DROP, cell_paths::FORK, cell_paths::DISCARD_FORK, cell_paths::RESTORE,
            cell_paths::SEAL_TERMINAL, cell_paths::SUSPEND, cell_paths::RESUME,
        ] {
            for status in [
                unauthorized_status("expired"), Status::unauthenticated("revoked"), forbidden_status("not granted"),
                Status::invalid_argument("malformed"),
            ] {
                let refusal = refused(path, status);
                assert_eq!(refusal.effect(), Effect::MayHaveApplied, "{path}");
                assert!(refusal.appended_nothing);
            }
        }
        assert_eq!(refused(cell_paths::HEADS, forbidden_status("not granted")).effect(), Effect::NotApplied);
    }

    #[test]
    fn a_mutating_lifecycle_action_cancelled_after_dispatch_may_have_applied() {
        use crate::protocol::status::lost_effect;

        for verb in [Verb::Create, Verb::Drop, Verb::Fork, Verb::DiscardFork, Verb::Attach, Verb::Restore,
            Verb::SealTerminal, Verb::Suspend, Verb::Resume, Verb::DecideLossHolds, Verb::RotateGrantRoot] {
            assert_eq!(lost_effect(verb), RefusalEffect::MayHaveApplied, "{verb:?}");
        }
        for verb in [Verb::ReadSuspension, Verb::ListForks, Verb::ReadLossHolds] {
            assert_eq!(lost_effect(verb), RefusalEffect::NotApplied, "{verb:?}");
        }
    }
}
