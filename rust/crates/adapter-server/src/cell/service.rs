//! The passive tonic gRPC service `rtdb.cell.v1.Cell` (Pass N §3.3): the cell's lifecycle actions, its directory
//! reads (heads, seals after a cut, restore chains, fork-filter openings, grant roots, the pool feed's position, poll
//! and head replay, serving scopes) and the watch session that carries database subscriptions and the pool feed,
//! served on the pool's one HTTP/2 listener behind the shared admission ([`rtdb_grpc::admission`]).
//!
//! Each RPC decodes its typed request, binds the cell route it drives to the admitted principal (and, for a directory
//! read, the request's `writer_epoch`), and answers through the transport-free verbs ([`crate::verbs`]). A
//! directory read goes directly to its evidence route and wakes no database.

use std::{
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use futures::{Stream, StreamExt, stream::BoxStream};
use prost::Message;
use rtdb_adapter_api::cell_paths;
use rtdb_adapter_api::evidence::recovery_certificate::{self, CellCoverageRead};
use rtdb_auth::{Principal, Right};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_effects::WallClock;
use rtdb_auth::chain::ChainAdmission;
use rtdb_grpc::{
    admission::{Admitted, AdmittedRoutes, PublicCall, Route},
    origin::RequestOrigin,
};
use rtdb_value::error::Anomaly;
use tonic::{
    Request, Response, Status, Streaming,
    body::Body,
    server::{Grpc, NamedService, StreamingService, UnaryService},
};
use tonic_prost::ProstCodec;
use tower::Service;

use crate::verbs::{self, WatchRequest, WatchSubscription};
use rtdb_adapter_protocol::{
    RefusalEffect, Verb, anomaly_refusal, proto,
    status::{
        RefusalVerbExt, cancelled_status, forbidden_status, status_from_anomaly, status_from_external, status_from_refusal,
        unauthorized_status, unsupported_status,
    },
    watch_bytes_refusal, watch_memory, watch_subscription_refusal,
};
use rtdb_adapter_cell::heads::route::{BoundHeads, NodeHeads};
use rtdb_adapter_cell::lifecycle::{BoundLifecycle, PoolLifecycle};

/// The largest request or reply message the service decodes or encodes.
pub const MAX_MESSAGE_BYTES: usize = rtdb_adapter_protocol::change_feed::MAX_GRPC_MESSAGE_BYTES;

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;
type Replies<T> = BoxStream<'static, Result<T, Status>>;

/// The cell routes one node serves; an absent route's calls are refused `Unsupported`.
#[derive(Clone, Default)]
pub struct CellRoutes {
    /// Database lifecycle actions under the admitted assignment grant.
    pub lifecycle: Option<Arc<PoolLifecycle>>,
    /// The directory reads and the watch session.
    pub heads: Option<Arc<NodeHeads>>,
    /// Cell-scoped lifecycle transitions forwarded to the control desk.
    pub control_lifecycle: Option<Arc<rtdb_cell::control::ControlLifecycleClient>>,
    pub recovery_coverage: Option<Arc<dyn CellCoverageRead>>,
}

struct Inner {
    routes: CellRoutes,
    /// Admits the capability chain a watch subscription presents of its own; absent, such a subscription is refused.
    chains: Option<ChainAdmission>,
    wall: Arc<dyn WallClock>,
}

/// The passive tonic service of `rtdb.cell.v1.Cell`. The listener serves it only behind its admission
/// ([`rtdb_grpc::admission::AdmissionLayer::admit`]).
#[derive(Clone)]
pub struct CellService(Arc<Inner>);

impl CellService {
    /// `chains` is the listener admission's ([`rtdb_grpc::admission::AdmissionLayer::chains`]).
    pub fn new(routes: CellRoutes, chains: Option<ChainAdmission>, wall: Arc<dyn WallClock>) -> Self {
        Self(Arc::new(Inner { routes, chains, wall }))
    }
}

impl NamedService for CellService {
    const NAME: &'static str = cell_paths::SERVICE;
}

impl AdmittedRoutes for CellService {
    fn route(path: &str) -> Option<Route> {
        match path {
            cell_paths::WATCH_SESSION => Some(Route::Watch),
            cell_paths::GRANT_ROOTS => Some(Route::Public),
            cell_paths::ROTATE_GRANT_ROOT => Some(Route::Public),
            cell_paths::HEADS | cell_paths::SEALS_AFTER | cell_paths::RESTORE_CHAIN | cell_paths::FORK_FILTER_OPENING
            | cell_paths::FEED_POSITION | cell_paths::POOL_WATCH | cell_paths::POOL_HEAD_REPLAY
            | cell_paths::ARMED_DEADLINES | cell_paths::PENDING_OWNER_COUNTER_WAKES | cell_paths::FIRED_DEADLINES | cell_paths::SERVING_SCOPE | cell_paths::ROUTE | cell_paths::ROUTE_CHANGES | cell_paths::ROUTE_SNAPSHOT | cell_paths::POOL_ENVELOPE | cell_paths::CONFIRM_SCOPES | cell_paths::CREATE
            | cell_paths::DROP | cell_paths::RETIRE_POOL
            | cell_paths::FORK | cell_paths::DISCARD_FORK | cell_paths::ATTACH | cell_paths::RESTORE
            | cell_paths::SEAL_TERMINAL | cell_paths::SUSPEND | cell_paths::READ_SUSPENSION | cell_paths::RESUME => Some(Route::Ordinary),
            _ => None,
        }
    }

    fn refusal(status: Status) -> Status {
        status_from_external(status, RefusalEffect::NotApplied)
    }
}

fn pre(error: Anomaly) -> Status {
    status_from_anomaly(error, RefusalEffect::NotApplied)
}

/// Charges a request's bytes, `expansion` times over, to the call's memory scope for as long as the reservation lives.
fn charge(memory: &Arc<MemoryBudget>, bytes: usize, expansion: usize) -> Result<Arc<MemoryReservation>, Status> {
    memory.reserve(bytes.saturating_mul(expansion).saturating_add(512)).map_err(pre)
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

/// The effect a lifecycle action's cancellation carries: a mutating action may have applied once dispatched.
fn lifecycle_effect(verb: Verb) -> RefusalEffect {
    if verb.is_mutating() { RefusalEffect::MayHaveApplied } else { RefusalEffect::NotApplied }
}

/// The directory and watch entry points use Read except for the pool envelope, which any capability of the cell may
/// read. Configured principals are authorized by the directory routes.
fn capability_admits(admitted: &Admitted, verb: Verb) -> Result<(), Status> {
    let Some(capability) = admitted.principal().capability() else { return Ok(()) };
    match verb {
        Verb::PoolEnvelope => Ok(()),
        Verb::PoolWatch | Verb::PoolHeadReplay | Verb::ArmedDeadlines | Verb::PendingOwnerCounterWakes | Verb::FiredDeadlines | Verb::FeedPosition | Verb::WatchSession | Verb::SealsAfter
        | Verb::ForkFilterOpening | Verb::ConfirmScopes | Verb::ServingScope | Verb::Route | Verb::RouteChanges | Verb::RouteSnapshot
        | Verb::Heads => {
            if capability.rights().contains(Right::Read) {
                Ok(())
            } else {
                Err(forbidden_status("The capability does not grant read access"))
            }
        }
        _ => Err(forbidden_status("The capability does not admit this cell call")),
    }
}

macro_rules! lifecycle {
    ($(#[$doc:meta])* $name:ident, $verb:ident, $request:ty, $reply:ty) => {
        $(#[$doc])*
        async fn $name(&self, request: Request<$request>) -> Result<Response<$reply>, Status> {
            let admitted = Admitted::of(&request)?;
            let body = request.into_inner();
            let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
            let backend = self.lifecycle(&admitted)?;
            Ok(Response::new(run(&admitted, verbs::$name(&backend, body), lifecycle_effect(Verb::$verb)).await??))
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

    /// The heads of up to 1024 databases, read from their directory head registers.
    async fn heads(&self, request: Request<proto::HeadsRequest>) -> Result<Response<proto::HeadsReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, Verb::Heads)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        Ok(Response::new(run(&admitted, verbs::heads(&backend, body), RefusalEffect::NotApplied).await??))
    }

    /// The seals of one database after a cut.
    async fn seals_after(&self, request: Request<proto::SealsAfterRequest>) -> Result<Response<proto::SealsAfterReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, Verb::SealsAfter)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        Ok(Response::new(run(&admitted, verbs::seals_after(&backend, body), RefusalEffect::NotApplied).await??))
    }

    /// One page of a database's authenticated restore chain.
    async fn restore_chain(&self, request: Request<proto::RestoreChainRequest>) -> Result<Response<proto::RestoreChainReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, Verb::RestoreChain)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        Ok(Response::new(run(&admitted, verbs::restore_chain(&backend, body), RefusalEffect::NotApplied).await??))
    }

    /// The opening of a fork's filter.
    async fn fork_filter_opening(&self, request: Request<proto::ForkFilterOpeningRequest>) -> Result<Response<proto::ForkFilterOpeningReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, Verb::ForkFilterOpening)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        Ok(Response::new(run(&admitted, verbs::fork_filter_opening(&backend, body), RefusalEffect::NotApplied).await??))
    }

    /// The pool feed's current position over the requested intervals.
    async fn feed_position(&self, request: Request<proto::FeedPositionRequest>) -> Result<Response<proto::FeedPositionReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, Verb::FeedPosition)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        Ok(Response::new(run(&admitted, verbs::feed_position(&backend, body), RefusalEffect::NotApplied).await??))
    }

    /// One poll of the pool feed.
    async fn pool_watch(&self, request: Request<proto::PoolWatchRequest>) -> Result<Response<proto::PoolWatchReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, Verb::PoolWatch)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        Ok(Response::new(run(&admitted, verbs::pool_watch(&backend, body), RefusalEffect::NotApplied).await??))
    }

    /// One page of a replay of the pool's retained head transitions.
    async fn pool_head_replay(&self, request: Request<proto::PoolHeadReplayRequest>) -> Result<Response<proto::PoolHeadReplayReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, Verb::PoolHeadReplay)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        Ok(Response::new(run(&admitted, verbs::pool_head_replay(&backend, body), RefusalEffect::NotApplied).await??))
    }

    /// One page of the pool's armed row deadlines.
    async fn armed_deadlines(&self, request: Request<proto::ArmedDeadlinesRequest>) -> Result<Response<proto::ArmedDeadlinesReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, Verb::ArmedDeadlines)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        Ok(Response::new(run(&admitted, verbs::armed_deadlines(&backend, body), RefusalEffect::NotApplied).await??))
    }

    async fn pending_owner_counter_wakes(
        &self, request: Request<proto::PendingOwnerCounterWakesRequest>,
    ) -> Result<Response<proto::PendingOwnerCounterWakesPage>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, Verb::PendingOwnerCounterWakes)?;
        let body = request.into_inner();
        if body.writer_epoch == 0 || body.continuation.len() > rtdb_database::read_tokens::MAX_OWNER_COUNTER_CURSOR_BYTES {
            return Err(rtdb_adapter_api::status::invalid_request_status("Invalid owner counter wake scope or cursor"));
        }
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, None)?;
        let page = run(&admitted, backend.pending_owner_counter_wakes(body), RefusalEffect::NotApplied).await?
            .map_err(|reason| status_from_refusal(proto::Refusal::new(reason, RefusalEffect::NotApplied),
                "Owner counter wake recovery refused"))?;
        Ok(Response::new(page))
    }

    /// One page of the pool's fired, unclaimed row deadlines.
    async fn fired_deadlines(&self, request: Request<proto::FiredDeadlinesRequest>) -> Result<Response<proto::FiredDeadlinesReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, Verb::FiredDeadlines)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        Ok(Response::new(run(&admitted, verbs::fired_deadlines(&backend, body), RefusalEffect::NotApplied).await??))
    }

    /// One database's serving scope.
    async fn serving_scope(&self, request: Request<proto::ServingScopeRequest>) -> Result<Response<proto::ServingScopeReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, Verb::ServingScope)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        let answer = async {
            let mut reply = verbs::serving_scope(&backend, body).await?;
            self.attach_recovery_coverage(std::slice::from_mut(&mut reply)).await;
            Ok::<_, Status>(reply)
        };
        Ok(Response::new(run(&admitted, answer, RefusalEffect::NotApplied).await??))
    }

    /// Where one database lives: its pool and route generation, from the cell's route register.
    async fn database_route(&self, request: Request<proto::RouteRequest>) -> Result<Response<proto::RouteReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, Verb::Route)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, None)?;
        Ok(Response::new(run(&admitted, verbs::database_route(&backend, body), RefusalEffect::NotApplied).await??))
    }

    /// The serving pool's limits and headroom, under any capability of the cell; bound to no writer epoch.
    async fn pool_envelope(&self, request: Request<proto::PoolEnvelopeRequest>) -> Result<Response<proto::PoolEnvelopeReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, Verb::PoolEnvelope)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, None)?;
        Ok(Response::new(run(&admitted, verbs::pool_envelope(&backend, body), RefusalEffect::NotApplied).await??))
    }

    /// Admit the pool lifecycle grant and forward the act to the control process.
    async fn retire_pool(&self, request: Request<proto::RetirePoolRequest>) -> Result<Response<proto::RetirePoolReply>, Status> {
        use proto::{Empty, refusal::Reason, retire_pool_reply::Outcome};
        use rtdb_cell::{lifecycle::desk::PoolRetirement, records::LifecycleOutcome};

        let admitted = Admitted::of(&request)?;
        let chain = request.metadata().get(rtdb_auth::CAPABILITY_CHAIN_HEADER).map(|value| value.as_encoded_bytes().to_vec());
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let mut handed_off = false;
        let result = async {
            if body.writer_epoch.is_some() {
                return Err(Reason::InvalidRequest(Empty {}));
            }
            let mode = match proto::PoolRetirementMode::try_from(body.mode) {
                Ok(proto::PoolRetirementMode::RetireIfEmpty) => PoolRetirement::RetireIfEmpty,
                Ok(proto::PoolRetirementMode::BeginDrain) => PoolRetirement::BeginDrain,
                Err(_) => return Err(Reason::InvalidRequest(Empty {})),
            };
            let capability = admitted.principal().capability()
                .filter(|capability| capability.leaf().admits_pool_retirement())
                .ok_or(Reason::Unauthorized(Default::default()))?;
            let proved_key = admitted.origin().proof.key()
                .filter(|key| *key == capability.subject_key())
                .ok_or(Reason::Unauthorized(Default::default()))?;
            capability.check(self.0.wall.now()).map_err(|error| {
                anomaly_refusal(&error).unwrap_or_else(|| Reason::Unauthorized(Default::default()))
            })?;
            let chain = chain.ok_or(Reason::Unauthorized(Default::default()))?;
            let pool = rtdb_cell::peer::data_pool(&body.pool).map_err(|error| {
                anomaly_refusal(&error).unwrap_or(Reason::InvalidRequest(Empty {}))
            })?;
            let backend = self.0.routes.control_lifecycle.as_ref().ok_or(Reason::Unsupported(proto::refusal::Unsupported {
                feature: "RetirePool".into(),
            }))?;
            handed_off = true;
            let state = backend.retire(pool, mode, body.retry_key.to_vec(), chain, proved_key).await
                .map_err(|error| anomaly_refusal(&error).unwrap_or(Reason::Unavailable(Empty {})))?;
            match state {
                LifecycleOutcome::PoolRetired { pool, position } => {
                    Ok(Outcome::Retired(proto::PoolRetired { pool: pool.to_string(), position: position.0 }))
                }
                LifecycleOutcome::PoolDraining { pool, position } => {
                    Ok(Outcome::Draining(proto::PoolDraining { pool: pool.to_string(), position: position.0 }))
                }
                _ => Err(Reason::Unavailable(Empty {})),
            }
        };
        let outcome = match admitted.cancellation().run_until_cancelled(result).await {
            Some(Ok(state)) => state,
            Some(Err(reason)) => Outcome::Refusal(proto::Refusal::for_verb(Verb::RetirePool, reason, handed_off)),
            None => {
                let effect = if handed_off { lifecycle_effect(Verb::RetirePool) } else { RefusalEffect::NotApplied };
                return Err(cancelled_status(effect));
            }
        };
        Ok(Response::new(proto::RetirePoolReply { outcome: Some(outcome) }))
    }

    /// One pool's route changes after an exclusive pool-local cursor, under Read on the cell.
    async fn route_changes(&self, request: Request<proto::RouteChangesRequest>) -> Result<Response<proto::RouteChangesReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, Verb::RouteChanges)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, None)?;
        Ok(Response::new(run(&admitted, verbs::route_changes(&backend, body), RefusalEffect::NotApplied).await??))
    }

    /// One page of routes in the selected pool, under Read on the cell.
    async fn route_snapshot(&self, request: Request<proto::RouteSnapshotRequest>) -> Result<Response<proto::RouteSnapshotReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, Verb::RouteSnapshot)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, None)?;
        Ok(Response::new(run(&admitted, verbs::route_snapshot(&backend, body), RefusalEffect::NotApplied).await??))
    }

    /// Up to 1024 databases' serving scopes.
    async fn confirm_scopes(&self, request: Request<proto::ConfirmScopesRequest>) -> Result<Response<proto::ConfirmScopesReply>, Status> {
        let admitted = Admitted::of(&request)?;
        capability_admits(&admitted, Verb::ConfirmScopes)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.directory(&admitted, body.writer_epoch)?;
        let answer = async {
            let mut reply = verbs::confirm_scopes(&backend, body).await?;
            self.attach_recovery_coverage(&mut reply.scopes).await;
            Ok::<_, Status>(reply)
        };
        Ok(Response::new(run(&admitted, answer, RefusalEffect::NotApplied).await??))
    }

    async fn attach_recovery_coverage(&self, replies: &mut [proto::ServingScopeReply]) {
        use proto::serving_scope_reply::Outcome;

        let Some(port) = &self.0.routes.recovery_coverage else { return };
        let Some(cell) = replies.iter().find_map(|reply| match &reply.outcome {
            Some(Outcome::Scope(scope)) => Some(scope.cell.clone()),
            _ => None,
        }) else { return };
        let Ok(Some((certificate, view))) = port.latest(&cell).await else { return };
        if view.fence.is_some() { return; }
        let Ok(cut) = recovery_certificate::verify_latest_cell_cut(&certificate, &cell, &view) else { return };
        for reply in replies {
            if matches!(&reply.outcome, Some(Outcome::Scope(scope)) if scope.cell == cell)
                && let Ok(database) = uuid::Uuid::from_slice(&reply.database_id)
            {
                reply.recovery_coverage = recovery_certificate::covered_cut(&cut, database).ok();
            }
        }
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
    async fn rotate_grant_root(&self, request: Request<proto::RotateGrantRootRequest>) -> Result<Response<proto::RotateGrantRootReply>, Status> {
        use proto::{Empty, refusal::{Reason, Unsupported}, rotate_grant_root_reply::Outcome};
        use rtdb_trust::rotation::Rotation;
        use rtdb_value::names::RootId;

        let call = PublicCall::of(&request)?;
        let body = request.into_inner();
        let _charged = charge(call.memory(), body.encoded_len(), 32)?;
        let mut handed_off = false;
        let result = async {
            let invalid = || Reason::InvalidRequest(Empty {});
            let root_id = RootId::try_from(body.root_id).map_err(|_| invalid())?;
            if body.from_version == 0 {
                return Err(invalid());
            }
            let rotation = Rotation {
                root_id,
                from_version: body.from_version,
                ceiling: serde_json::from_slice(&body.maximum_scope).map_err(|_| invalid())?,
                rule: serde_json::from_slice(&body.next_rule).map_err(|_| invalid())?,
                signatures: body.signatures.into_iter().map(|signature| signature.to_vec()).collect(),
            };
            let desk = self.0.routes.control_lifecycle.as_ref().ok_or_else(|| Reason::Unsupported(Unsupported {
                feature: "RotateGrantRoot".into(),
            }))?;
            handed_off = true;
            let version = desk.rotate_grant_root(rotation).await
                .map_err(|error| anomaly_refusal(&error).unwrap_or(Reason::Unavailable(Empty {})))?;
            Ok(proto::GrantRootRotated { set_version: version, root_version: version })
        };
        let outcome = match call.cancellation().run_until_cancelled(result).await {
            Some(Ok(rotated)) => Outcome::Rotated(rotated),
            Some(Err(reason)) => Outcome::Refusal(proto::Refusal::for_verb(Verb::RotateGrantRoot, reason, handed_off)),
            None => {
                let effect = if handed_off { lifecycle_effect(Verb::RotateGrantRoot) } else { RefusalEffect::NotApplied };
                return Err(cancelled_status(effect));
            }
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
        capability_admits(&admitted, Verb::WatchSession)?;
        let route = Arc::clone(self.0.routes.heads.as_ref()
            .ok_or_else(|| unsupported_status("cell.watch", "The watch session is not served on this listener"))?);
        let memory = watch_memory(admitted.memory());
        let reply_memory = Arc::clone(&memory);
        let commands = request.into_inner().map(|command| {
            let command = command.map_err(|error| match error.code() {
                tonic::Code::OutOfRange => verbs::watch_command_too_large(),
                _ => status_from_external(error, RefusalEffect::NotApplied),
            })?;
            let bytes = command.encoded_len();
            Ok((command, bytes))
        });
        let service = self.clone();
        let principal = Arc::clone(admitted.principal());
        let origin = admitted.origin();
        let mut replies = verbs::watch_session(commands, memory, move |request, memory| {
            let (route, service, principal, origin) = (Arc::clone(&route), service.clone(), Arc::clone(&principal), origin.clone());
            async move {
                let chain = request.capability_chain();
                let principal = if chain.is_empty() {
                    principal
                } else {
                    service.subscription(chain, origin, &principal).await
                        .map_err(|error| watch_subscription_refusal(&error))?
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
        });
        let replies: Replies<proto::WatchSessionReply> = Box::pin(async_stream::try_stream! {
            while let Some(reply) = next(&admitted, &mut replies).await? {
                let _charged = reply_memory.reserve(reply.encoded_len().saturating_add(512)).map_err(|_| status_from_refusal(
                    proto::Refusal::new(watch_bytes_refusal(), RefusalEffect::NotApplied),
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
    lifecycle!(read_suspension, ReadSuspension, proto::ReadSuspensionRequest, proto::ReadSuspensionReply);
    lifecycle!(resume, Resume, proto::ResumeRequest, proto::ResumeReply);
}

/// The answer to a path this service does not serve.
fn unimplemented() -> http::Response<Body> {
    unsupported_status("cell.method", "Unknown rtdb.cell.v1.Cell method").into_http()
}

macro_rules! unary {
    ($service:expr, $request:expr, $handler:ident, $req:ty, $reply:ty) => {
        unary!($service, $request, $handler, $req, $reply, ProstCodec::default())
    };
    ($service:expr, $request:expr, $handler:ident, $req:ty, $reply:ty, $codec:expr) => {{
        struct Method(CellService);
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
            let mut grpc = Grpc::new($codec)
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_MESSAGE_BYTES);
            Ok(grpc.unary(Method(service), request).await)
        })
    }};
}

impl Service<http::Request<Body>> for CellService {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let service = self.clone();
        match request.uri().path() {
            cell_paths::WATCH_SESSION => {
                struct Method(CellService);
                impl StreamingService<proto::WatchSessionRequest> for Method {
                    type Response = proto::WatchSessionReply;
                    type ResponseStream = Replies<proto::WatchSessionReply>;
                    type Future = BoxFuture<Result<Response<Self::ResponseStream>, Status>>;
                    fn call(&mut self, request: Request<Streaming<proto::WatchSessionRequest>>) -> Self::Future {
                        let service = self.0.clone();
                        Box::pin(async move { service.watch_session(request).await })
                    }
                }
                Box::pin(async move {
                    // A command larger than a watch session admits is refused before it is decoded.
                    let mut grpc = Grpc::new(ProstCodec::default())
                        .max_decoding_message_size(rtdb_adapter_protocol::watch::MAX_WATCH_COMMAND_BYTES)
                        .max_encoding_message_size(MAX_MESSAGE_BYTES);
                    Ok(grpc.streaming(Method(service), request).await)
                })
            }
            cell_paths::HEADS => unary!(service, request, heads, proto::HeadsRequest, proto::HeadsReply),
            cell_paths::SEALS_AFTER => unary!(service, request, seals_after, proto::SealsAfterRequest, proto::SealsAfterReply),
            cell_paths::RESTORE_CHAIN => {
                unary!(service, request, restore_chain, proto::RestoreChainRequest, proto::RestoreChainReply)
            }
            cell_paths::FORK_FILTER_OPENING => {
                unary!(service, request, fork_filter_opening, proto::ForkFilterOpeningRequest, proto::ForkFilterOpeningReply)
            }
            cell_paths::GRANT_ROOTS => unary!(service, request, grant_roots, proto::GrantRootsRequest, proto::GrantRootsReply),
            cell_paths::ROTATE_GRANT_ROOT => unary!(service, request, rotate_grant_root, proto::RotateGrantRootRequest, proto::RotateGrantRootReply),
            cell_paths::FEED_POSITION => {
                unary!(service, request, feed_position, proto::FeedPositionRequest, proto::FeedPositionReply)
            }
            cell_paths::POOL_WATCH => unary!(service, request, pool_watch, proto::PoolWatchRequest, proto::PoolWatchReply),
            cell_paths::POOL_HEAD_REPLAY => {
                unary!(service, request, pool_head_replay, proto::PoolHeadReplayRequest, proto::PoolHeadReplayReply)
            }
            cell_paths::ARMED_DEADLINES => {
                unary!(service, request, armed_deadlines, proto::ArmedDeadlinesRequest, proto::ArmedDeadlinesReply)
            }
            cell_paths::PENDING_OWNER_COUNTER_WAKES => unary!(
                service, request, pending_owner_counter_wakes, proto::PendingOwnerCounterWakesRequest, proto::PendingOwnerCounterWakesPage
            ),
            cell_paths::FIRED_DEADLINES => {
                unary!(service, request, fired_deadlines, proto::FiredDeadlinesRequest, proto::FiredDeadlinesReply)
            }
            cell_paths::SERVING_SCOPE => {
                unary!(service, request, serving_scope, proto::ServingScopeRequest, proto::ServingScopeReply)
            }
            cell_paths::ROUTE => unary!(service, request, database_route, proto::RouteRequest, proto::RouteReply),
            cell_paths::RETIRE_POOL => unary!(service, request, retire_pool, proto::RetirePoolRequest, proto::RetirePoolReply),
            cell_paths::ROUTE_CHANGES => {
                unary!(service, request, route_changes, proto::RouteChangesRequest, proto::RouteChangesReply)
            }
            cell_paths::ROUTE_SNAPSHOT => {
                unary!(service, request, route_snapshot, proto::RouteSnapshotRequest, proto::RouteSnapshotReply)
            }
            cell_paths::POOL_ENVELOPE => {
                unary!(service, request, pool_envelope, proto::PoolEnvelopeRequest, proto::PoolEnvelopeReply)
            }
            cell_paths::CONFIRM_SCOPES => {
                unary!(service, request, confirm_scopes, proto::ConfirmScopesRequest, proto::ConfirmScopesReply)
            }
            cell_paths::CREATE => unary!(service, request, create, proto::CreateRequest, proto::CreateReply, rtdb_adapter_protocol::decode::data::CheckedRequestCodec::default()),
            cell_paths::DROP => unary!(service, request, drop_database, proto::DropRequest, proto::DropReply),
            cell_paths::FORK => unary!(service, request, fork, proto::ForkRequest, proto::ForkReply, rtdb_adapter_protocol::decode::data::CheckedRequestCodec::default()),
            cell_paths::DISCARD_FORK => unary!(service, request, discard_fork, proto::ForkRequest, proto::ForkDiscardReply, rtdb_adapter_protocol::decode::data::CheckedRequestCodec::default()),
            cell_paths::ATTACH => unary!(service, request, attach, proto::AttachRequest, proto::AttachReply),
            cell_paths::RESTORE => unary!(service, request, restore, proto::RestoreRequest, proto::RestoreReply, rtdb_adapter_protocol::decode::data::CheckedRequestCodec::default()),
            cell_paths::SEAL_TERMINAL => {
                unary!(service, request, seal_terminal, proto::SealTerminalRequest, proto::SealTerminalReply)
            }
            cell_paths::SUSPEND => unary!(service, request, suspend, proto::SuspendRequest, proto::SuspendReply),
            cell_paths::READ_SUSPENSION => {
                unary!(service, request, read_suspension, proto::ReadSuspensionRequest, proto::ReadSuspensionReply)
            }
            cell_paths::RESUME => unary!(service, request, resume, proto::ResumeRequest, proto::ResumeReply),
            _ => Box::pin(async move { Ok(unimplemented()) }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DIRECTORY: [&str; 16] = [
        cell_paths::HEADS, cell_paths::SEALS_AFTER, cell_paths::RESTORE_CHAIN, cell_paths::FORK_FILTER_OPENING,
        cell_paths::FEED_POSITION, cell_paths::POOL_WATCH, cell_paths::POOL_HEAD_REPLAY,
        cell_paths::ARMED_DEADLINES, cell_paths::PENDING_OWNER_COUNTER_WAKES, cell_paths::FIRED_DEADLINES, cell_paths::SERVING_SCOPE, cell_paths::ROUTE,
        cell_paths::ROUTE_CHANGES, cell_paths::ROUTE_SNAPSHOT, cell_paths::POOL_ENVELOPE,
        cell_paths::CONFIRM_SCOPES,
    ];
    const LIFECYCLE: [&str; 11] = [
        cell_paths::RETIRE_POOL,
        cell_paths::CREATE, cell_paths::DROP, cell_paths::FORK, cell_paths::DISCARD_FORK, cell_paths::ATTACH,
        cell_paths::RESTORE, cell_paths::SEAL_TERMINAL, cell_paths::SUSPEND, cell_paths::READ_SUSPENSION, cell_paths::RESUME,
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

    #[test]
    fn an_unknown_cell_method_is_unimplemented_with_a_typed_refusal() {
        let response = unimplemented();
        let code = response.headers().get("grpc-status").expect("grpc-status");
        assert_eq!(code, (tonic::Code::Unimplemented as i32).to_string().as_str());
        assert!(response.headers().contains_key("grpc-status-details-bin"), "the refusal rides in the status details");
    }

    #[test]
    fn a_mutating_lifecycle_action_cancelled_after_dispatch_may_have_applied() {
        for verb in [Verb::RetirePool, Verb::Create, Verb::Drop, Verb::Fork, Verb::DiscardFork, Verb::Attach, Verb::Restore,
            Verb::SealTerminal, Verb::Suspend, Verb::Resume, Verb::RotateGrantRoot] {
            assert_eq!(lifecycle_effect(verb), RefusalEffect::MayHaveApplied, "{verb:?}");
        }
        assert_eq!(lifecycle_effect(Verb::ReadSuspension), RefusalEffect::NotApplied);
    }
}
