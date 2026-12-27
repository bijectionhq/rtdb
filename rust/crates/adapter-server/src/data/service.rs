//! The passive tonic gRPC service `rtdb.data.v1.Data` (Pass N §3.3): typed-table reads, submits, the typed change
//! feed, holds, writer handoff, erase status, and the data directory reads, served on the pool's one HTTP/2 listener
//! behind the shared admission ([`rtdb_grpc::admission`]).
//!
//! Each RPC decodes its typed request, resolves the database its `database` field names (on this node's catalog, or
//! through pool ingress, which may relay a writer call to the writer's node over [`rtdb_adapter_api::DataClient`]),
//! binds the call to that database under the admitted principal and the request's `writer_epoch`, and answers through
//! the unary executors or a streaming protocol driver. Bound replies are re-checked against the call's
//! attachment before it leaves, and every read page is handed to the connection's answer egress under its custody
//! delivery grant.

use crate::protocol::charge;
use crate::dispatch::{streaming_route, unary_route};

mod publication;
mod fences;
mod globals;
pub(crate) use globals::relayed_globals;
mod owner_counters;
mod index_coverage;
mod reaction_lanes;
mod recovery;
mod family;
pub(in crate::data) mod page_release;
mod unary;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unary_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod call_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod index_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod service_step;
mod directory;
use call_step::{Carried, Leaves, Listener, Needed, PageWitness, ReplyKind, Sweep, Values, carried, enters_scoped, has, leaves, page_fits, page_witness, reads_parked, sweeps_on};
use index_step::{Asked, Named, Served, serve};
use super::writer_step::{Entry, Needs, WriterVerb, enter, needs, read_needs, reopens};
use unary::{UnaryRequest, WriterRoute, refusal, relay_effect, relay_unary};
use unary_step::UnaryBudget;
mod family_subjects;
use family::FamilyRelay;
use family_subjects::FamilySubjects;

use rtdb_adapter_api::evidence::edep;
use crate::protocol::status::observe_wire_edep;
use rtdb_adapter_api::requirement::REQUIRE_HEADER;
use rtdb_adapter_api::status::invalid_request_status;
use crate::protocol::requirement::require_data_features;
use crate::protocol::database::to_wire;
use std::{
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures::{Stream, StreamExt, TryStreamExt as _, stream::BoxStream};
use prost::Message;
use rtdb_adapter_api::{DataClient, data_paths};
use rtdb_auth::{AnswerRelease, Right};
use rtdb_value::traffic_lane::HEADER as TRAFFIC_LANE_HEADER;
use rtdb_budget::{
    memory::MemoryReservation,
    traffic_lane::{LaneConcurrencyGate, LaneConcurrencyLimits, LanePermit, TrafficLane},
};
use rtdb_database::ReadConsistency;
use rtdb_database::delivery::{DeliveryCutoff, DeliveryGrant, RelayWitness, cleared::Cleared, egress::{StreamEgress, routed_answer_cutoff, stream::ReleasedFrames}, parse_relay_witness_header, relay_witness_header};
use crate::cell::heads::route::{BoundFenceLineage, BoundHeads, NodeHeads, OwnerFeedOpen, OwnerFeedPort};
use crate::verbs;
use crate::protocol::{
    continuation, DecodedSubmit, ReadStream, RefusalEffect, Verb, effect_for,
    change_feed::{FeedFrame, pin_asked},
    release::{UnaryAnswer, released_reply},
    renewed::Renewed,
    proto::{self, SubmitRequest, refusal::Reason},
    status::{
        cancelled_status, feed_effect, feed_status, forbidden_status, internal_status, pin_needs_write, read_status, settled_refusal, status_from_anomaly,
        RefusalVerbExt as _, WriteStatus, status_from_external, status_from_refusal, unavailable_status, unsupported_status, write_of,
    },
};
use rtdb_auth::chain::ChainAdmission;
use rtdb_grpc::admission::{Admitted, AdmittedRoutes, Route};
use rtdb_grpc::origin::GATEWAY_RELAY_WITNESS_HEADER;
use rtdb_identity::network_caps::{CellChannel, RelaySession};
use rtdb_database::feeds::{AdapterReadDelivery, AdapterReadGrant};
use rtdb_database::serving::{ServingAttachment, ServingCatalog, check_attachment};
use bijection_effects::{Monotonic, RelayAnchor, Tick, WallClock};
use rtdb_typed::read::ReadReport;
use rtdb_value::{coord::{Cut, DatabaseId}, ending::{Stop, WriteState}, error::Anomaly, scope::{DecisionScope, ScopeFilter}};
use rtdb_value::cell::Cell;
use rtdb_adapter_api::pool_relay::{FAMILY_RELAY_FEATURE, OWNER_RELAY_FEATURE};
use tonic::{
    Request, Response, Status, Streaming,
    body::Body,
    metadata::MetadataMap,
    server::NamedService,
    transport::Channel,
};
#[cfg(test)]
use tower::Service;

use super::adapter::{AdapterIngress, Call, FeedPort, Serves, FollowerFanout, PublicationTarget, ReadCall, ReadIndexRouting, ReaderTarget, Reading, SuspendedReader, WriteCall, WriterTarget, publication_target, right_of};
use crate::protocol::decode::data::{DecodedChangesOpen, DecodedSealedChanges, DecodedEraseStatus, DecodedHandoff, DecodedPinFeed, DecodedPlanJoinOrder, DecodedRaiseFloor, DecodedRead, DecodedReadIndex, DecodedReleaseFeedPin, ReadCodec, ReadFrame, CheckedRequestCodec, KeyedRequestCodec, require_read_request_budget};
use crate::protocol::read_step::{PageCut, ReadCut, ReadPath, ReadSeat, may_leave, read_path, read_seat, relayed_cut};
use rtdb_adapter_api::typed::ReadAt;
use rtdb_adapter_api::typed::planning::{PlanSelector, plan_join_order_answer_to_wire};

/// The largest request or reply message the service decodes or encodes.
pub const MAX_MESSAGE_BYTES: usize = crate::protocol::change_feed::MAX_GRPC_MESSAGE_BYTES;
const READ_INDEX_HEADER: &str = "x-rtdb-read-index-bin";
const READ_INDEX_SIGNED_CUT_HEADER: &str = "x-rtdb-read-index-signed-cut-bin";
const DEFAULT_DATA_SCAN_CONCURRENCY: usize = 64;

type Replies<T> = BoxStream<'static, Result<T, Status>>;
/// The answers of a submit session. Each failure says how far the requests without an answer had come.
type SubmitReplies = BoxStream<'static, Result<proto::SubmitReply, WriteStatus>>;

/// What a node's data service reaches beyond the bound database: every call drives the bound database's session
/// attachment directly.
#[derive(Clone)]
pub enum DataRoutes {
    /// A node serving only its own catalog: a request is served on the database its catalog attaches under the name,
    /// the data directory reads are refused `Unsupported`, and a handoff places nothing.
    Catalog,
    /// A pool member.
    Pool(PoolData),
}

/// A pool member's data routes.
#[derive(Clone)]
pub struct PoolData {
    /// Each request is routed by its `database` field, read locally and written on, or relayed to, the database's writer.
    pub ingress: Arc<dyn AdapterIngress>,
    /// The batched directory reads: sealed changes, pending row dues, retained footprint, logical census.
    pub heads: Arc<NodeHeads>,
    /// Where the deployment places a handed-off writer's successor; absent, a handoff places nothing and the
    /// deployment's own timers wake the database again.
    pub successor: Option<Arc<rtdb_cell::handoff::HandToSuccessor>>,
}

struct Inner {
    catalog: Arc<dyn ServingCatalog>,
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
    routes: DataRoutes,
    family_subjects: Option<FamilySubjects>,
    /// The listener admission's chain admission, which admits each change-feed interest's own chain; absent, the
    /// listener admits no capability chain.
    chains: Option<ChainAdmission>,
    /// Lane-isolated scan/read concurrency gate preserving interactive headroom under bulk/background saturation.
    scan_admission: Arc<LaneConcurrencyGate>,
    /// How long one read may take. It bounds a read whose caller states no deadline, or a later one.
    read_time: Duration,
}

/// The passive tonic service of `rtdb.data.v1.Data`. The listener serves it only behind its admission
/// ([`rtdb_grpc::admission::AdmissionLayer::admit`]).
#[derive(Clone)]
pub struct DataService(Arc<Inner>);

impl DataService {
    /// `chains` is the listener admission's ([`rtdb_grpc::admission::AdmissionLayer::chains`]).
    pub fn new(
        catalog: Arc<dyn ServingCatalog>,
        monotonic: Arc<dyn Monotonic>,
        wall: Arc<dyn WallClock>,
        routes: DataRoutes,
        chains: Option<ChainAdmission>,
        read_time: Duration,
    ) -> Self {
        Self::with_scan_admission(
            catalog,
            monotonic,
            wall,
            routes,
            chains,
            LaneConcurrencyGate::with_total(DEFAULT_DATA_SCAN_CONCURRENCY),
            read_time,
        )
    }

    pub fn with_scan_admission(
        catalog: Arc<dyn ServingCatalog>,
        monotonic: Arc<dyn Monotonic>,
        wall: Arc<dyn WallClock>,
        routes: DataRoutes,
        chains: Option<ChainAdmission>,
        scan_admission: Arc<LaneConcurrencyGate>,
        read_time: Duration,
    ) -> Self {
        let family_subjects = match (&routes, &chains) {
            (DataRoutes::Pool(pool), Some(chains)) => Some(FamilySubjects {
                ingress: Arc::clone(&pool.ingress),
                chains: chains.clone(),
                catalog: Arc::clone(&catalog),
                monotonic: Arc::clone(&monotonic),
                wall: Arc::clone(&wall),
            }),
            _ => None,
        };
        Self(Arc::new(Inner { catalog, monotonic, wall, routes, chains, family_subjects, scan_admission, read_time }))
    }

    pub fn scan_admission(&self) -> &Arc<LaneConcurrencyGate> {
        &self.0.scan_admission
    }
}

impl NamedService for DataService {
    const NAME: &'static str = data_paths::SERVICE;
}

impl AdmittedRoutes for DataService {
    fn route(path: &str) -> Option<Route> {
        match path {
            data_paths::FAMILY_RELAY_CAPABILITIES => Some(Route::FamilyRelayCapabilities),
            data_paths::FAMILY_MEMBER_PAGE | data_paths::DESCENDANT_BINDING_PROBE => Some(Route::FamilyMember),
            data_paths::SUBMIT | data_paths::ADMIT_PUBLICATION_PART | data_paths::PUBLISH | data_paths::PUBLISH_PAGES | data_paths::ABANDON
            | data_paths::ERASE_STATUS | data_paths::READ_RECOVERY_CERTIFICATE | data_paths::PIN_FEED | data_paths::RELEASE_FEED_PIN
            | data_paths::READ_PIN_REGISTER | data_paths::HANDOFF | data_paths::RAISE_FLOOR | data_paths::READ_INDEX | data_paths::SWAP_FENCE_LINEAGE
                => Some(Route::Writer),
            data_paths::READ | data_paths::PLAN_JOIN_ORDER | data_paths::FAMILY_SCAN | data_paths::PLACE | data_paths::PLACE_CENSUS | data_paths::READ_FENCES
            | data_paths::OWNER_COUNTER_PAGE | data_paths::READ_GLOBAL_GENERATIONS | data_paths::OBSERVE_TRANSITIONS | data_paths::SUBSCRIBE_GLOBAL_CHANGES
            | data_paths::WATCH_INDEX_COVERAGE | data_paths::LOOKUP_REACTION_LANE | data_paths::LOOKUP_REACTION_LAYOUT => Some(Route::Read),
            data_paths::SEALED_READ | data_paths::PENDING_ROW_DUES | data_paths::REACTION_DEBT
            | data_paths::RETAINED_FOOTPRINT | data_paths::RESTORABLE_FLOORS | data_paths::RETAINED_FLOOR | data_paths::LOGICAL_CENSUS
            | data_paths::CAPABILITIES | data_paths::LIST_FENCE_ENROLLMENTS | data_paths::READ_FENCE_ACTOR => Some(Route::Ordinary),
            data_paths::CHANGES => Some(Route::OwnerChanges),
            data_paths::SEALED_CHANGES => Some(Route::OwnerSealedChanges),
            _ => None,
        }
    }

    fn refusal(path: &str, status: Status) -> Status {
        match Verb::from_path(path) {
            Some(verb) => WriteStatus::before(verb, status).into_status(),
            None => status_from_external(status, RefusalEffect::NotApplied),
        }
    }

    fn write_state(path: &str) -> WriteState { write_of(path) }

    fn stopped(stop: Stop, write: WriteState) -> Status {
        match stop {
            Stop::StatementTime => read_time_status(RefusalEffect::NotApplied),
            Stop::CallDeadline | Stop::Cancel | Stop::NodeStop =>
                status_from_anomaly(rtdb_grpc::status::stopped(stop, write), RefusalEffect::NotApplied),
        }
    }

    /// The read time of the node ends each call that reads rows and answers. A caller may state no deadline, and what such a
    /// call holds, its memory, its cut and its place among the reads, is held until it ends. A family scan has its own limit.
    /// A feed and a watch wait for what is not written yet, and the time of a write is its caller's.
    fn statement_time(&self, path: &str) -> Option<Duration> {
        matches!(path, data_paths::READ | data_paths::PLAN_JOIN_ORDER | data_paths::SEALED_READ | data_paths::FAMILY_MEMBER_PAGE
            | data_paths::PLACE | data_paths::PLACE_CENSUS | data_paths::OWNER_COUNTER_PAGE | data_paths::READ_GLOBAL_GENERATIONS | data_paths::OBSERVE_TRANSITIONS
            | data_paths::LOOKUP_REACTION_LANE | data_paths::LOOKUP_REACTION_LAYOUT).then_some(self.0.read_time)
    }
}

/// A typed read or a join plan, as far as it decides where it runs.
struct ReadRoute<'a> {
    name: &'a str,
    database: Option<DatabaseId>,
    writer_epoch: Option<u64>,
    at: ReadCut,
    seat: ReadSeat,
    want_signed_cut: bool,
    /// The certificate of the writer that a peer relayed with the read.
    index: Option<CertifiedCut>,
}

/// Where a read runs: here, or at a peer, which gets the certificate of the writer if there is one.
enum ReadPlaced {
    Here(ReadCall, Held),
    Peer(CellChannel, Option<CertifiedCut>),
}

/// Retains the pool writer or local replica admission for the call.
struct Held {
    _ingress: Option<Box<dyn Send + Sync>>,
}

/// Where an admitted writer call, or a change feed (`C`, a read call), runs.
enum Placed<C = WriteCall> {
    /// On this node's catalog attachment, bound to the call.
    Here(C, Held),
    /// On the writer's node, over the peer relay.
    Peer(CellChannel),
}

/// Whether the writer, here or at a peer, refused because its database is suspended.
fn names_suspension(status: &Status) -> bool {
    crate::protocol::decode_status_refusal(status).is_some_and(|refusal| matches!(refusal.reason, Some(Reason::Suspended(_))))
}

fn pre(error: Anomaly) -> Status {
    crate::protocol::status::status_from_anomaly(error, RefusalEffect::NotApplied)
}

/// Runs `work` until the call is cancelled.
async fn run<T>(admitted: &Admitted, work: impl Future<Output = T>, effect: RefusalEffect) -> Result<T, Status> {
    admitted.cancellation().run_until_cancelled(work).await.ok_or_else(|| cancelled_status(effect))
}

const DEADLINE_EXCEEDED_CODE: rtdb_value::error::Code = rtdb_value::error::Code::new(
    "rtdb.adapter/deadline-exceeded",
    rtdb_value::error::Kind::Interrupted(rtdb_value::error::InterruptedKind::DeadlineExceeded),
);

pub(crate) fn deadline_exceeded_status(effect: RefusalEffect) -> Status {
    status_from_anomaly(
        Anomaly::from_code(DEADLINE_EXCEEDED_CODE, "The request deadline expired"),
        effect,
    )
}

const READ_TIME_CODE: rtdb_value::error::Code = rtdb_value::error::Code::new(
    "rtdb.adapter/read-time",
    rtdb_value::error::Kind::Interrupted(rtdb_value::error::InterruptedKind::DeadlineExceeded),
);

fn read_time_status(effect: RefusalEffect) -> Status {
    status_from_anomaly(
        Anomaly::from_code(READ_TIME_CODE, "The read took longer than this node allows (typedReadTimeout). Read less at a time"),
        effect,
    )
}

/// The status of `admitted` at its deadline.
fn over_status(admitted: &Admitted, effect: RefusalEffect) -> Status {
    if admitted.ends_by_node_time() { read_time_status(effect) } else { deadline_exceeded_status(effect) }
}

/// Runs `work` until the call is cancelled or its deadline comes.
async fn run_until<T>(
    admitted: &Admitted,
    monotonic: &dyn Monotonic,
    deadline: Option<Tick>,
    work: impl Future<Output = T>,
    effect: RefusalEffect,
) -> Result<T, Status> {
    let Some(cutoff) = deadline else {
        return run(admitted, work, effect).await;
    };
    let in_time = call_step::time_left(cutoff.checked_duration_since(monotonic.now()).map(|left| left.as_nanos()));
    match call_step::opening(admitted.cancellation().is_cancelled(), in_time) {
        call_step::Opening::Runs => {}
        call_step::Opening::Cancelled => return Err(cancelled_status(effect)),
        call_step::Opening::Over => return Err(over_status(admitted, effect)),
    }
    tokio::select! {
        biased;
        _ = admitted.cancellation().cancelled() => Err(cancelled_status(effect)),
        _ = monotonic.sleep_until(cutoff) => Err(over_status(admitted, effect)),
        output = work => Ok(output),
    }
}

async fn next<T>(
    admitted: &Admitted, replies: &mut (impl Stream<Item = Result<T, Status>> + Unpin), effect: RefusalEffect,
) -> Result<Option<T>, Status> {
    run(admitted, replies.next(), effect).await?
        .transpose()
        .map_err(|error| status_from_external(error, effect))
}

async fn next_until<T>(
    admitted: &Admitted,
    monotonic: &dyn Monotonic,
    deadline: Option<Tick>,
    replies: &mut (impl Stream<Item = Result<T, Status>> + Unpin),
    effect: RefusalEffect,
) -> Result<Option<T>, Status> {
    run_until(admitted, monotonic, deadline, next(admitted, replies, effect), effect).await?
}

pub(super) struct RequestControls {
    #[allow(dead_code)]
    pub(super) lane: TrafficLane,
    pub(super) deadline: Option<Tick>,
    pub(super) _scan_permit: Option<LanePermit>,
}

fn parse_traffic_lane(metadata: &MetadataMap) -> Result<TrafficLane, Status> {
    let mut values = metadata.get_all(TRAFFIC_LANE_HEADER).iter();
    let first = values.next();
    let lane = first.and_then(|value| value.to_str().ok()).and_then(TrafficLane::parse);
    let told = match (first.is_some(), values.next().is_some()) {
        (false, _) => call_step::Values::None,
        (true, false) => call_step::Values::One,
        (true, true) => call_step::Values::More,
    };
    match (call_step::lane_named(told, lane.is_some()), lane) {
        (call_step::LaneNamed::Interactive, _) => Ok(TrafficLane::Interactive),
        (call_step::LaneNamed::Named, Some(lane)) => Ok(lane),
        _ => Err(invalid_request_status("traffic lane metadata must name one known lane")),
    }
}

fn remaining_deadline(monotonic: &dyn Monotonic, deadline: Option<Tick>, effect: RefusalEffect) -> Result<Option<Duration>, Status> {
    let Some(cutoff) = deadline else {
        return Ok(None);
    };
    let remaining = cutoff
        .checked_duration_since(monotonic.now())
        .filter(|remaining| call_step::time_left(Some(remaining.as_nanos())))
        .ok_or_else(|| deadline_exceeded_status(effect))?;
    Ok(Some(remaining))
}

/// Where a change feed's frames take the keeper witness the next hop judges them by (Lean
/// `Logkeeper.WitnessedTime.Relay`).
pub(crate) enum FeedWitness {
    /// The feed is not routed: its frames carry no witness.
    Unrouted,
    /// This node serves the feed for a routed caller: each control reply and each released batch carries a fresh keeper
    /// round of the database it reads, with that frame's window capped from the round's floor.
    Origin(Arc<dyn Serves>),
    /// This node relays the feed to a routed caller: each frame keeps the origin's witness unchanged, which the next
    /// hop judges by its own anchor.
    Forward,
}

/// A change feed's frames as its own HTTP/2 stream carries them: a control reply as it comes, and each frame of a released
/// batch only while the batch's release lasts, checked as the response body pulls it into the stream. A control frame
/// that carries an answer is refused, since only a release lets one in.
fn released_feed(
    mut feed: Replies<FeedFrame>, monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>, witness: FeedWitness,
) -> BoxStream<'static, Result<proto::ChangesReply, Status>> {
    Box::pin(async_stream::try_stream! {
        while let Some(frame) = feed.next().await {
            match frame? {
                FeedFrame::Control(mut reply) => {
                    if crate::protocol::change_feed::answers(&reply) {
                        Err(internal_status("A change feed answer reached its stream without a release", RefusalEffect::NotApplied))?;
                    }
                    let window = DeliveryCutoff::answer_window(Arc::clone(&monotonic), Arc::clone(&wall));
                    let source = frame_witness(&witness, &window).await?;
                    reply.relay_witness = service_step::frame_delivery(source, reply.relay_witness.take())
                        .map_err(|_| relay_read_deadline())?;
                    yield reply;
                }
                FeedFrame::Released(replies, release) => {
                    let mut frames = ReleasedFrames::cleared(replies, release, Arc::clone(&monotonic), Arc::clone(&wall))
                        .map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;
                    let source = frame_witness(&witness, frames.cutoff()).await?;
                    while let Some(reply) = frames.next_frame() {
                        let mut reply = reply.map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;
                        reply.relay_witness = service_step::frame_delivery(source.clone(), reply.relay_witness.take())
                            .map_err(|_| relay_read_deadline())?;
                        yield reply;
                    }
                }
            }
        }
    })
}

/// Sample the serving keeper once per control window or released batch, before pulling any frame.
async fn frame_witness(
    witness: &FeedWitness, window: &DeliveryCutoff,
) -> Result<service_step::FrameSource<proto::RelayWitness>, Status> {
    use service_step::FrameSource;
    Ok(match witness {
        FeedWitness::Unrouted => FrameSource::Unrouted,
        FeedWitness::Origin(database) => FrameSource::Origin(to_wire_witness(&origin_witness(database.serving(), window).await?)),
        FeedWitness::Forward => FrameSource::Forward,
    })
}

/// The commands of a client for the next hop, and the failure that ends them. The next hop sees only the end of the stream,
/// so a relay gives that failure to the client after the last reply.
pub(crate) fn forwarded_commands<T: Send + 'static>(
    mut commands: impl Stream<Item = Result<T, Status>> + Send + Unpin + 'static,
) -> (impl Stream<Item = T> + Send + 'static, tokio::sync::oneshot::Receiver<Status>) {
    let (failure, failed) = tokio::sync::oneshot::channel();
    let forwarded = async_stream::stream! {
        while let Some(command) = commands.next().await {
            match command {
                Ok(command) => yield command,
                Err(error) => {
                    let _ = failure.send(error);
                    break;
                }
            }
        }
    };
    (forwarded, failed)
}

/// Each hop judges every received frame by the origin's witness it carries, carried forward from the hop's `anchor`,
/// sampled before it opened the feed upstream, and spends a fresh proof from the same authenticated channel for it. The
/// hop keeps the meet of the frames' witnesses (`RelayWitness::meet`: the first ceiling, the latest floor), each of a
/// round begun after its anchor. A feed may outlive any one batch, so the witness travels on the frame itself, and a
/// routed downstream receives the origin's witness unchanged.
pub(crate) fn relayed_feed(
    mut replies: Replies<proto::ChangesReply>, session: RelaySession, anchor: RelayAnchor,
    monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>, routed: bool,
) -> Replies<proto::ChangesReply> {
    let ticks = Arc::clone(&monotonic);
    let feed = async_stream::try_stream! {
        let mut held: Option<RelayWitness> = None;
        while let Some(reply) = replies.next().await {
            let reply = reply?;
            let arrived = from_wire_witness(reply.relay_witness.as_ref().ok_or_else(relay_read_deadline)?)?;
            let judged = held.map_or(arrived, |held| held.meet(&arrived));
            held = Some(judged);
            let release = AnswerRelease::relayed(session.answer(), &judged, &anchor, &ticks)
                .ok_or_else(relay_read_deadline)?;
            yield FeedFrame::Released(Cleared::relayed(vec![reply], &judged), release);
        }
    };
    released_feed(Box::pin(feed), monotonic, wall, if routed { FeedWitness::Forward } else { FeedWitness::Unrouted })
}

/// The custody delivery grant of the page a read is about to hand off; a read with no delivery fence is refused.
async fn read_grant(admitted: &Admitted, view: &dyn AdapterReadDelivery) -> Result<AdapterReadGrant, Status> {
    let grant = run(admitted, view.grant(admitted.cancellation()), RefusalEffect::NotApplied).await?.map_err(pre)?;
    if !grant.is_bounded() {
        return Err(unavailable_status("The adapter read has no delivery fence", RefusalEffect::NotApplied));
    }
    Ok(grant)
}

/// Hands a page to the connection's answer egress under its custody grant, consuming the `release` authority for it,
/// and, on a routed call, under the routed cutoff.
fn handoff(
    egress: &StreamEgress, grant: DeliveryGrant, release: AnswerRelease, cutoff: Option<DeliveryCutoff>,
) -> Result<(), Status> {
    egress.admit(grant, release, cutoff).map_err(pre)
}

/// The caller's current Read authority over one page the read is about to hand off.
async fn read_release(admitted: &Admitted, call: &ReadCall) -> Result<AnswerRelease, Status> {
    run(admitted, call.answer_release(), RefusalEffect::NotApplied).await?
        .map_err(|reason| status_from_refusal(settled_refusal(reason),
            "The current Read authority cannot release the page"))
}

fn needed(feature: &str) -> Needed {
    match feature {
        OWNER_RELAY_FEATURE => Needed::OwnerFeeds,
        rtdb_typed::owner_counter::FEATURE => Needed::OwnerCounters,
        FAMILY_RELAY_FEATURE | family_subjects::FEATURE | "typed.unit-binding-adoption" | "typed.unit-binding-lineage" => Needed::FamilySubjects,
        _ => Needed::Nothing,
    }
}

fn advertised_capabilities(owner_feeds: bool, family_subjects: bool, owner_counters: bool) -> proto::Capabilities {
    let mut reply = verbs::capabilities();
    reply.features.retain(|name| has(Listener { owner_feeds, family_subjects, owner_counters }, needed(name)));
    reply
}

fn require_features(metadata: &MetadataMap, owner_feeds: bool, family_subjects: bool, owner_counters: bool) -> Result<(), Status> {
    require_data_features(metadata.as_ref(), |name| has(Listener { owner_feeds, family_subjects, owner_counters }, needed(name)))
}

/// Opens a data client over the peer relay to the writer's node.
async fn relay_to_peer(peer: CellChannel) -> Result<DataClient<Channel>, Status> {
    let channel = rtdb_grpc::client::channel(tonic::transport::Endpoint::from_static("http://data-relay"), peer.into_stream()).await
        .map_err(|_| unavailable_status("The writer relay did not connect", RefusalEffect::NotApplied))?;
    Ok(DataClient::new(channel)
        .max_decoding_message_size(MAX_MESSAGE_BYTES).max_encoding_message_size(MAX_MESSAGE_BYTES))
}

/// The one check of what a caller holds before a data call opens anything. `whole` says that the call needs a caller that sees
/// every row of the database, which a capability has to show as a configured account does.
fn authorize(admitted: &Admitted, name: &str, needed: Right, whole: bool, pool: Option<&str>) -> Result<(), Status> {
    let principal = admitted.principal();
    let capability = principal.capability();
    authorize_configured_principal(principal, capability.is_some(), name, needed, pool.is_some())?;
    // A birth-gated Erase is decided at the exact birth when the call binds its attachment.
    let holds = service_step::capability_holds_right(capability.is_some(), capability.is_some_and(|c| c.held_rights().contains(needed)));
    let of_pool = service_step::capability_matches_pool(
        pool.is_some(),
        capability.is_some(),
        pool.is_some_and(|p| capability.is_some_and(|c| c.pool().as_str() == p)),
    );
    let every_row = principal.reader_scope(name) == ScopeFilter::Unrestricted;
    match enter(holds, whole, every_row, pool.map(|_| !name.is_empty()), of_pool) {
        Entry::Admitted => Ok(()),
        Entry::HidesRows => Err(pre(rtdb_principal::hides_rows())),
        denied => Err(authorize_entry_refusal(denied, needed)),
    }
}

fn authorize_configured_principal(
    principal: &rtdb_auth::Principal, has_capability: bool, name: &str, needed: Right, has_pool: bool,
) -> Result<(), Status> {
    if !has_capability {
        principal.authorize_scoped(name, needed).map_err(pre)?;
    }
    if service_step::needs_scoped_read_check(has_capability, has_pool, matches!(needed, Right::Read | Right::Erase)) {
        principal.authorize_scoped(name, Right::Read).map_err(pre)?;
    }
    Ok(())
}

fn authorize_entry_refusal(entry: Entry, needed: Right) -> Status {
    match entry {
        Entry::LacksRight => forbidden_status(lacks_right_message(needed)),
        Entry::NeedsName => invalid_request_status("A pool data request requires its database field"),
        Entry::AnotherPool => forbidden_status("The capability names another pool"),
        Entry::HidesRows => pre(rtdb_principal::hides_rows()),
        Entry::Admitted => forbidden_status("The capability does not grant access"),
    }
}

fn lacks_right_message(needed: Right) -> &'static str {
    match needed {
        Right::Read => "The capability does not grant read access",
        Right::ReadFootprint => "The capability does not grant footprint access",
        Right::HandoffWriter => "The capability does not grant writer handoff",
        Right::Erase => "The capability does not grant erasure",
        _ => "The capability does not grant write access",
    }
}

/// The request `message` relayed to the writer's node, under the caller's own credentials.
fn relayed<T>(metadata: &MetadataMap, message: T) -> Request<T> {
    let mut request = Request::new(message);
    for header in ["authorization", rtdb_auth::CAPABILITY_CHAIN_HEADER, TRAFFIC_LANE_HEADER] {
        if let Some(value) = metadata.get(header) {
            request.metadata_mut().insert(header, value.clone());
        }
    }
    for value in metadata.get_all(REQUIRE_HEADER).iter() {
        request.metadata_mut().append(REQUIRE_HEADER, value.clone());
    }
    request
}

fn relayed_with_deadline<T>(
    metadata: &MetadataMap,
    message: T,
    monotonic: &dyn Monotonic,
    deadline: Option<Tick>,
    effect: RefusalEffect,
) -> Result<Request<T>, Status> {
    let mut request = relayed(metadata, message);
    if let Some(remaining) = remaining_deadline(monotonic, deadline, effect)? {
        request.set_timeout(remaining);
    }
    Ok(request)
}

fn read_reservation(whole: usize, resumed: usize) -> Result<usize, Status> {
    call_step::read_charge(whole, resumed).ok_or_else(|| {
        internal_status("The encoded Read and continuation sizes cannot be charged", RefusalEffect::NotApplied)
    })
}

/// The query admission charges the request without its observational flag.
fn read_request_bytes(request: &mut proto::ReadRequest) -> usize {
    let report_work = std::mem::take(&mut request.report_work);
    let bytes = request.encoded_len();
    request.report_work = report_work;
    bytes
}

/// Renders bare peer failures with the effect of this RPC.
fn relayed_reply<T>(
    reply: Result<Result<Response<T>, Status>, Status>,
    effect: RefusalEffect,
) -> Result<Response<T>, Status> {
    reply?.map_err(|error| status_from_external(error, effect))
}

/// The origin's keeper witness a routed unary answer carries in its response metadata
/// ([`relay_witness_header`]); none, more than one, or a malformed one is no witness, and a hop with no witness is
/// refused (Lean `Relay.dropped_witness_refused`).
pub(crate) fn relay_witness(metadata: &MetadataMap) -> Option<RelayWitness> {
    let values = metadata.get_all(GATEWAY_RELAY_WITNESS_HEADER);
    let mut values = values.iter();
    let first = values.next().and_then(|value| parse_relay_witness_header(value.to_str().ok()?));
    service_step::single_witness(first, values.next().is_some())
}

/// Puts `witness` on a routed answer's response metadata, in place of any other.
pub(crate) fn set_relay_witness(metadata: &mut MetadataMap, witness: &RelayWitness) -> Result<(), Status> {
    let value = relay_witness_header(witness).parse().map_err(|_| relay_read_deadline())?;
    metadata.insert(GATEWAY_RELAY_WITNESS_HEADER, value);
    Ok(())
}

pub(crate) fn to_wire_witness(witness: &RelayWitness) -> proto::RelayWitness {
    proto::RelayWitness {
        floor_us: Some(witness.floor_us), ceiling_us: Some(witness.ceiling_us), deadline_us: Some(witness.deadline_us),
    }
}

/// The witness that a peer sent. One that lacks a time is no witness: read as zero, a lost ceiling would let the answer out for
/// the whole window.
pub(crate) fn from_wire_witness(witness: &proto::RelayWitness) -> Result<RelayWitness, Status> {
    let proto::RelayWitness { floor_us: Some(floor_us), ceiling_us: Some(ceiling_us), deadline_us: Some(deadline_us) } = *witness else {
        return Err(relay_read_deadline());
    };
    Ok(RelayWitness { floor_us, ceiling_us, deadline_us })
}

/// The witness a routed answer served here carries: a fresh keeper round of `database`, joined after the request
/// arrived, with `cutoff`'s remaining window capped from its floor (`HostedDatabase::relay_witness`).
pub(crate) async fn origin_witness(
    database: &rtdb_database::serving::HostedDatabase, cutoff: &DeliveryCutoff,
) -> Result<RelayWitness, Status> {
    database.relay_witness(cutoff).await.map_err(pre)
}

/// One authenticated answer, judged by the origin's witness it carries, and that witness for the next hop.
pub(crate) struct RelayAnswer {
    pub(crate) release: AnswerRelease,
    pub(crate) cutoff: DeliveryCutoff,
    pub(crate) witness: RelayWitness,
}

impl RelayAnswer {
    /// Judges `witness` carried forward from `anchor`, this hop's sample before it sent the request, and the peer's
    /// certificate as a credential on that same carried witness ([`AnswerRelease::relayed`]); `None` unless
    /// Logkeeper's rule says "not yet" and the credential is live. The cutoff is monotonic-only: no host wall clock
    /// bounds a relayed answer ([`DeliveryCutoff::relayed_window`]).
    pub(crate) fn new(
        peer: &RelaySession, witness: RelayWitness, anchor: &RelayAnchor, monotonic: &Arc<dyn Monotonic>,
    ) -> Option<Self> {
        let release = AnswerRelease::relayed(peer.answer(), &witness, anchor, monotonic)?;
        let cutoff = DeliveryCutoff::relayed_window(Arc::clone(monotonic))?.bounded_by(&release)?;
        Some(Self { release, cutoff, witness })
    }

    /// Spends the release on this hop's egress, and returns the origin's witness, unchanged, for a routed downstream.
    pub(crate) fn admit(self, egress: &StreamEgress) -> Option<RelayWitness> {
        egress.admit_relay(self.release, self.cutoff).ok()?;
        Some(self.witness)
    }
}

fn relay_read_deadline() -> Status {
    unavailable_status("The peer answer has no live delivery deadline", RefusalEffect::NotApplied)
}

fn read_index_refusal(reason: Reason) -> Status {
    status_from_refusal(settled_refusal(reason), "The writer refused the read index")
}

/// Refuses a page from a peer that lies at another cut than its read asks, below the `certified` basis that went with the read,
/// or in another database than that basis.
fn check_relayed_page(asked: ReadCut, certified: Option<&Cut>, cut: Option<&proto::Cut>, page: PageCut) -> Result<(), Status> {
    let same_db = match (certified, cut) {
        (Some(basis), Some(cut)) => cut.database_id[..] == basis.database_id()[..],
        _ => false,
    };
    let same = service_step::relayed_page_database_matches(certified.is_some(), cut.is_some(), same_db);
    if !same || !may_leave(relayed_cut(asked, certified.map(|basis| basis.position())), page) {
        return Err(internal_status("The peer answered at another cut than the read asks", RefusalEffect::NotApplied));
    }
    Ok(())
}

#[derive(Debug, PartialEq)]
struct CertifiedCut {
    basis: Cut,
    signed_cut: Option<proto::SignedCut>,
}

fn values<T>(mut values: impl Iterator<Item = T>) -> (Values, Option<T>) {
    match (values.next(), values.next()) {
        (None, _) => (Values::None, None),
        (Some(value), None) => (Values::One, Some(value)),
        (Some(_), Some(_)) => (Values::More, None),
    }
}

/// The certificate of the writer that a peer sent with a read, and the signed cut that the read asked for with it.
fn carried_index(
    relayed: bool, metadata: &MetadataMap, takes: bool, asks_cover: bool,
) -> Result<Option<(Cut, Option<proto::SignedCut>)>, Status> {
    let (certificates, covers) = (metadata.get_all_bin(READ_INDEX_HEADER), metadata.get_all_bin(READ_INDEX_SIGNED_CUT_HEADER));
    let ((certificates, certificate), (covers, cover)) = (values(certificates.iter()), values(covers.iter()));
    let signed = match carried(relayed, certificates, covers, takes, asks_cover) {
        Carried::Nothing => return Ok(None),
        Carried::Certificate { signed } => signed,
        Carried::CoverAlone => return Err(invalid_request_status("A signed cut requires its peer read index")),
        Carried::NotAPeer => return Err(forbidden_status("A read index requires a pool peer relay")),
        Carried::NoneFits => return Err(invalid_request_status("A certified read carries one peer read index")),
        Carried::CoverUnasked => return Err(invalid_request_status("A peer read index carries at most its requested signed cut")),
    };
    Ok(Some(decode_carried_index_values(certificate, cover, signed)?))
}

fn decode_carried_index_values(
    certificate: Option<&tonic::metadata::BinaryMetadataValue>,
    cover: Option<&tonic::metadata::BinaryMetadataValue>,
    signed: bool,
) -> Result<(Cut, Option<proto::SignedCut>), Status> {
    let basis = decode_binary_metadata(certificate, "Invalid peer read index")?;
    let basis = Cut::from_bytes(&basis).map_err(pre)?;
    let cover = if signed { Some(decode_signed_cut_metadata(cover)?) } else { None };
    Ok((basis, cover))
}

fn decode_binary_metadata(value: Option<&tonic::metadata::BinaryMetadataValue>, message: &str) -> Result<bytes::Bytes, Status> {
    match value {
        Some(value) => value.to_bytes().map_err(|_| invalid_request_status(message)),
        None => Err(invalid_request_status(message)),
    }
}

fn decode_signed_cut_metadata(cover: Option<&tonic::metadata::BinaryMetadataValue>) -> Result<proto::SignedCut, Status> {
    let bytes = decode_binary_metadata(cover, "Invalid read index signed cut")?;
    proto::SignedCut::decode(bytes).map_err(|_| invalid_request_status("Invalid read index signed cut"))
}

fn read_reply_kind(reply: &proto::ReadReply) -> ReplyKind {
    match &reply.outcome {
        Some(proto::read_reply::Outcome::Page(_)) => ReplyKind::Page,
        Some(proto::read_reply::Outcome::Refusal(_)) => ReplyKind::Refusal,
        None => ReplyKind::Unnamed,
    }
}

fn ungranted() -> Status {
    internal_status("A read reply has no delivery grant", RefusalEffect::NotApplied)
}

fn peer_read_index(relayed: bool, metadata: &MetadataMap, request: &DecodedRead) -> Result<Option<CertifiedCut>, Status> {
    let Some((basis, signed_cut)) = carried_index(relayed, metadata, !request.describes, request.signed_cut.is_some())? else {
        return Ok(None);
    };
    // The peer supplies the actual writer tip. Only a scoped exact request
    // may select an older prefix, and only on the same database.
    let asked = match request.at {
        ReadAt::Head => Asked::Head,
        ReadAt::Exact(position) => Asked::Exact(position),
        ReadAt::AtLeast(_) | ReadAt::Speculative => Asked::Uncertified,
    };
    let named = index_step::named_database(
        request.database.map(|id| u128::from_be_bytes(id.0)), u128::from_be_bytes(basis.database_id()),
    );
    let basis = match serve(asked, named, request.writer_epoch.is_some(), basis.position()) {
        Served::At(position) => Cut::new(basis.database_id(), position),
        Served::AnotherHead => return Err(invalid_request_status("The requested head belongs to another database")),
        Served::AnotherPosition => return Err(invalid_request_status("The requested position belongs to another database")),
        Served::Outside => return Err(invalid_request_status("The read selector is outside the writer certificate")),
    };
    Ok(Some(CertifiedCut { basis, signed_cut }))
}

fn plan_selector_to_asked(at: PlanSelector) -> Asked {
    match at {
        PlanSelector::Head => Asked::Head,
        PlanSelector::Exact(position) => Asked::Exact(position),
        PlanSelector::AtLeast(_) => Asked::Uncertified,
    }
}

fn served_plan_basis(served: Served, basis: Cut) -> Result<Cut, Status> {
    match served {
        Served::At(position) => Ok(Cut::new(basis.database_id(), position)),
        Served::AnotherHead | Served::AnotherPosition => Err(invalid_request_status("The requested join plan belongs to another database")),
        Served::Outside => Err(invalid_request_status("The join plan selector is outside the writer certificate")),
    }
}

fn peer_plan_read_index(
    relayed: bool,
    metadata: &MetadataMap,
    request: &DecodedPlanJoinOrder,
) -> Result<Option<CertifiedCut>, Status> {
    let Some((basis, _)) = carried_index(relayed, metadata, true, false)? else {
        return Ok(None);
    };
    // A plan always names its database, so a foreign one is refused before its selector is looked at.
    if !service_step::plan_database_matches_basis(request.database == DatabaseId(basis.database_id())) {
        return Err(invalid_request_status("The requested join plan belongs to another database"));
    }
    let asked = plan_selector_to_asked(request.at);
    let basis = served_plan_basis(serve(asked, Named::Certified, request.writer_epoch.is_some(), basis.position()), basis)?;
    Ok(Some(CertifiedCut { basis, signed_cut: None }))
}

fn require_owner_scope(cross_pool: bool, scoped: bool) -> Result<(), Status> {
    if !enters_scoped(cross_pool, scoped) {
        return Err(forbidden_status("A cross-pool request requires an owner scope"));
    }
    Ok(())
}

fn owner_feed_refusal(reason: Reason, explanation: &str) -> Status {
    status_from_refusal(settled_refusal(reason), explanation)
}

/// The capability right a capability principal needs for a data directory read.
fn read_right(admitted: &Admitted) -> Result<(), Status> {
    match admitted.principal().capability() {
        Some(capability) if !capability.rights().contains(Right::Read) => {
            Err(forbidden_status("The capability does not grant read access"))
        }
        _ => Ok(()),
    }
}

impl DataService {
    fn supports_owner_feeds(&self) -> bool {
        matches!(&self.0.routes, DataRoutes::Pool(routes) if routes.heads.supports_owner_feeds())
    }

    fn supports_owner_counters(&self) -> bool {
        let (is_pool, supported) = match &self.0.routes {
            DataRoutes::Pool(routes) => (true, routes.heads.supports_owner_counters()),
            DataRoutes::Catalog => (false, false),
        };
        service_step::listener_heads_feature_supported(is_pool, supported)
    }

    fn family_member_routing(&self) -> Option<&dyn crate::data::adapter::FamilyMemberRouting> {
        self.0.family_subjects.as_ref().and_then(FamilySubjects::routing)
    }

    fn require_features(&self, metadata: &MetadataMap) -> Result<(), Status> {
        require_features(metadata, self.supports_owner_feeds(), self.family_member_routing().is_some(), self.supports_owner_counters())
    }

    pub(super) fn admit_controls(&self, admitted: &Admitted, metadata: &MetadataMap, acquire_scan_permit: bool) -> Result<RequestControls, Status> {
        let lane = parse_traffic_lane(metadata)?;
        let deadline = admitted.deadline();
        let reached = deadline.is_some_and(|cutoff| self.0.monotonic.now() >= cutoff);
        if service_step::scan_permit_expired(acquire_scan_permit, deadline.is_some(), reached) {
            return Err(over_status(admitted, RefusalEffect::NotApplied));
        }
        let scan_permit = acquire_scan_permit.then(|| self.0.scan_admission.try_acquire(lane).map_err(pre)).transpose()?;
        Ok(RequestControls { lane, deadline, _scan_permit: scan_permit })
    }

    /// Pool ingress, on a pool member.
    fn ingress(&self) -> Option<&Arc<dyn AdapterIngress>> {
        match &self.0.routes {
            DataRoutes::Pool(pool) => Some(&pool.ingress),
            DataRoutes::Catalog => None,
        }
    }

    fn read_indexes(&self) -> Option<&dyn ReadIndexRouting> {
        self.ingress().and_then(|ingress| ingress.read_indexes())
    }

    async fn certify_here(
        &self, admitted: &Admitted, reading: &ReadCall, request: &DecodedReadIndex, routing: &dyn ReadIndexRouting,
    ) -> Result<proto::ReadIndexReply, Status> {
        let database = reading.database_id();
        request.require_database(database).map_err(read_index_refusal)?;
        let index = run(admitted, reading.certify_read_index(), RefusalEffect::NotApplied).await?.map_err(read_index_refusal)?;
        if index.database_id() != database.0 {
            return Err(internal_status("The writer certified another database", RefusalEffect::NotApplied));
        }
        let signed_cut = if request.want_signed_cut {
            run(admitted, reading.signed_cut(index.position()), RefusalEffect::NotApplied).await?
        } else {
            None
        };
        self.check_read(admitted, reading.database())?;
        let fanout = routing.count_certified(database, self.0.monotonic.now());
        Ok(proto::ReadIndexReply {
            database_id: to_wire(database),
            position: Some(index.position()),
            followers: fanout.width.get(),
            ticket: fanout.ticket,
            signed_cut,
        })
    }

    async fn read_index(&self, request: Request<proto::ReadIndexRequest>) -> Result<Response<proto::ReadIndexReply>, Status> {
        let UnaryRequest { admitted, body, .. } = self.unary_request(request, UnaryBudget::Uncharged)?;
        if !admitted.origin().relayed {
            return Err(forbidden_status("A read index requires a pool peer relay"));
        }
        let routing = match (service_step::certify_read_index_admitted(admitted.origin().relayed, self.read_indexes().is_some()), self.read_indexes()) {
            (service_step::CertifyAdmit::Admitted, Some(routing)) => routing,
            (service_step::CertifyAdmit::NotRelayed, _) => return Err(forbidden_status("A read index requires a pool peer relay")),
            _ => return Err(forbidden_status("This process certifies no pool read index")),
        };
        let _charged = charge(admitted.memory(), body.encoded_len(), 1)?;
        let request = DecodedReadIndex::try_from(body)?;
        let Placed::Here(reading, _held) = self.at_writer(&admitted, &request.name, request.writer_epoch).await? else {
            return Err(unavailable_status("The certifying writer is no longer here", relay_effect(Verb::ReadIndex)));
        };
        Ok(Response::new(self.certify_here(&admitted, &reading, &request, routing).await?))
    }

    async fn place(&self, request: Request<proto::PlaceRequest>) -> Result<Response<proto::PlaceReply>, Status> {
        let request = self.unary_request(request, UnaryBudget::Read(1))?;
        let body = &request.body;
        let table = rtdb_adapter_api::typed::table(body.table.as_ref())?;
        let named = proto::place_request::Identity::told(body.identity.as_ref()).map_err(rtdb_adapter_api::status::field_refused)?.cloned();
        let visibility = request.admitted.principal().decision_visibility(&body.database);
        let binds_unit = binds_unit(&table, &body.key, &visibility);
        let route = WriterRoute { verb: WriterVerb::Place { binds_unit }, name: body.database.clone(), epoch: None };
        self.unary_writer_write(
            request, route,
            move |call, body, _, _| async move {
                let refused = |why| refusal(Verb::Place, why, "Place refused");
                if false { return Err(Status::internal("")); }
                if let Some(requested) = &named {
                    crate::protocol::database::admit(call.database_id(), requested).map_err(refused)?;
                }
                let cell = call.place_row(&table, &body.key).await.map_err(refused)?;
                Ok(place_reply(cell))
            },
            |mut client, request| async move { client.place(request).await },
        ).await
    }

    async fn place_census(&self, request: Request<proto::PlaceCensusRequest>) -> Result<Response<proto::PlaceCensusReply>, Status> {
        let report = ReadReport::default();
        self.place_census_with_report(request, &report).await.map_err(|error| read_status(error, &report))
    }

    #[allow(clippy::too_many_arguments)]
    async fn relay_place_census(
        &self, admitted: Admitted, egress: Arc<StreamEgress>, peer: CellChannel, metadata: &MetadataMap,
        body: proto::PlaceCensusRequest, deadline: Option<Tick>, report: &ReadReport,
    ) -> Result<Response<proto::PlaceCensusReply>, Status> {
        let session = peer.relay_member(self.ingress().ok_or_else(relay_read_deadline)?.pool()).map_err(pre)?;
        let anchor = RelayAnchor::sample(&self.0.monotonic);
        let mut reply = relay_unary(Verb::PlaceCensus, &admitted, self.0.monotonic.as_ref(), deadline, peer, metadata, body, |mut client, mut request| async move {
            request.metadata_mut().insert(GATEWAY_RELAY_WITNESS_HEADER, tonic::metadata::MetadataValue::from_static("forward"));
            client.place_census(request).await
        }).await?;
        observe_wire_edep(report, reply.get_ref().admitted_edep())?;
        self.admit_unary_relay_witness(&admitted, &session, &egress, &anchor, reply.metadata_mut())?;
        Ok(reply)
    }

    async fn place_census_with_report(
        &self, request: Request<proto::PlaceCensusRequest>, report: &ReadReport,
    ) -> Result<Response<proto::PlaceCensusReply>, Status> {
        use rtdb_typed::place_census::ObservedPage;

        let egress = rtdb_grpc::router::require_egress(request.extensions())?.clone();
        let UnaryRequest { admitted, metadata, body, _charge, controls, .. } = self.unary_request(request, UnaryBudget::Read(2))?;
        if !service_step::place_census_has_epoch(body.writer_epoch.is_some()) {
            return Err(forbidden_status("A place census requires the database's writer epoch"));
        }
        self.admit(&admitted, &body.database, Right::ReadFootprint)?;
        let (call, _held) = match self.at_writer(&admitted, &body.database, body.writer_epoch).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                return self.relay_place_census(admitted, egress, peer, &metadata, body, controls.deadline, report).await;
            }
        };
        let refused = |reason| status_from_refusal(settled_refusal(reason), "Place census refused");
        let database = call.database_id();
        crate::protocol::database::admit(database, &body.database_id).map_err(refused)?;
        let (table, start, limit) = decode_place_census_args(&body)?;
        let (ObservedPage { page, order_time, custody_edep }, delivery) = run_until(
            &admitted, self.0.monotonic.as_ref(), controls.deadline,
            call.place_census(table, start, limit, body.pin_id, report), RefusalEffect::NotApplied,
        ).await?.map_err(refused)?;
        let (next, range_witness) = encode_place_census_next(page.next);
        let cut = proto::Cut { database_id: to_wire(database), position: Some(page.cut.basis.position()), time_micros: Some(page.cut.system_time.0) };
        let clock_bounds = call.clock_bounds_evidence(&cut).map_err(refused)?;
        let mut reply = Response::new(proto::PlaceCensusReply {
            cut: Some(cut),
            places: page.places.into_iter().map(Into::into).collect(), next,
            range_witness,
            edep_evidence: edep::encode(custody_edep, edep::Opening::SingleLog, page.cut.basis.position()).map_err(pre)?,
            clock_bounds,
            order_time_micros: order_time.map(|time| time.as_micros()),
        });
        let grant = read_grant(&admitted, delivery.as_ref()).await?;
        let announced = self.announce_page(&admitted, &call, &grant).await?;
        announced.attach(reply.metadata_mut())?;
        self.release_page(&admitted, &call, &egress, grant, &announced).await?;
        Ok(reply)
    }

    async fn obtain_read_index(
        &self, admitted: &Admitted, request: DecodedReadIndex, metadata: &MetadataMap, routing: &dyn ReadIndexRouting,
    ) -> Result<(CertifiedCut, FollowerFanout), Status> {
        let certificate = match self.at_writer(admitted, &request.name, request.writer_epoch).await? {
            Placed::Here(reading, _held) => self.certify_here(admitted, &reading, &request, routing).await?,
            Placed::Peer(peer) => {
                let mut client = relay_to_peer(peer).await?;
                run(admitted, client.read_index(relayed(metadata, request.to_wire())), RefusalEffect::NotApplied).await?
                    .map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?.into_inner()
            }
        };
        let cut = certificate.position.and_then(|position| {
            let database_id = certificate.database_id.as_ref().try_into().ok()?;
            Some(Cut::new(database_id, position))
        }).ok_or_else(|| internal_status("Missing or invalid read index cut", RefusalEffect::NotApplied))?;
        request.require_database(DatabaseId(cut.database_id())).map_err(read_index_refusal)?;
        let width = std::num::NonZeroU32::new(certificate.followers)
            .ok_or_else(|| internal_status("Missing read index follower width", RefusalEffect::NotApplied))?;
        Ok((CertifiedCut { basis: cut, signed_cut: certificate.signed_cut }, FollowerFanout { width, ticket: certificate.ticket }))
    }

    /// Opens a read where [`read_path`] sends it. The writer of a suspended database refuses to certify a head, and then a
    /// head read that names no writer epoch is answered from the parked head.
    async fn place_read(&self, admitted: &Admitted, metadata: &MetadataMap, route: ReadRoute<'_>) -> Result<ReadPlaced, Status> {
        let name = route.name;
        let (head, certified, at_epoch) = (matches!(route.at, ReadCut::Head), route.seat == ReadSeat::Certified, route.writer_epoch.is_some());
        let refused = match self.place_serving_read(admitted, metadata, route).await {
            Err(refused) if reads_parked(names_suspension(&refused), head, certified, at_epoch) => refused,
            placed => return placed,
        };
        let Some(ingress) = self.ingress() else { return Err(refused) };
        self.admit_needs(admitted, name, read_needs(false))?;
        let Some(SuspendedReader { attachment, read, hold }) = ingress.suspended_reader(name, admitted.principal()).await.map_err(pre)? else {
            return Err(refused);
        };
        let reading = Reading::Replica { attachment, read, name: name.to_owned(), signed_cut: None };
        let call = self.unbound(admitted, None).bind_read(reading).map_err(pre)?;
        Ok(ReadPlaced::Here(call, Held { _ingress: Some(hold) }))
    }

    async fn place_serving_read(&self, admitted: &Admitted, metadata: &MetadataMap, route: ReadRoute<'_>) -> Result<ReadPlaced, Status> {
        let ReadRoute { name, database, writer_epoch, at, seat, want_signed_cut, index } = route;
        let placed = match read_path(seat, index, admitted.origin().relayed) {
            ReadPath::Writer => self.at_writer_for(admitted, name, writer_epoch, matches!(at, ReadCut::Speculative)).await?,
            ReadPath::Certified(index) => return self.place_certified_here(admitted, name, writer_epoch, index).await,
            ReadPath::Follower => match self.read_indexes().filter(|routing| routing.has_read_followers()) {
                Some(routing) => {
                    let ask = DecodedReadIndex { name: name.to_owned(), database, writer_epoch, want_signed_cut };
                    let (index, fanout) = self.obtain_read_index(admitted, ask, metadata, routing).await?;
                    let exact = match at {
                        ReadCut::Exact(position) => Some(position),
                        ReadCut::Head | ReadCut::AtLeast(_) | ReadCut::Speculative => None,
                    };
                    let Some((index, fanout)) = index_step::follower_index(exact, index.basis.position(), (index, fanout)) else {
                        return Err(unavailable_status("The writer has not certified the requested position", RefusalEffect::NotApplied));
                    };
                    let follower = routing.certified_follower(DatabaseId(index.basis.database_id()), fanout, admitted.origin()).await.map_err(pre)?;
                    return Ok(ReadPlaced::Peer(follower, Some(index)));
                }
                None => self.reader(admitted, name, writer_epoch, at).await?,
            },
            ReadPath::Open => self.reader(admitted, name, writer_epoch, at).await?,
        };
        Ok(placed_to_read_placed(placed))
    }

    async fn place_certified_here(
        &self, admitted: &Admitted, name: &str, writer_epoch: Option<u64>, index: CertifiedCut,
    ) -> Result<ReadPlaced, Status> {
        let (call, held) = self.certified_reader(admitted, name, writer_epoch, index).await?;
        Ok(ReadPlaced::Here(call, held))
    }

    async fn certified_reader(
        &self, admitted: &Admitted, name: &str, writer_epoch: Option<u64>, index: CertifiedCut,
    ) -> Result<(ReadCall, Held), Status> {
        let CertifiedCut { basis, signed_cut } = index;
        self.admit_needs(admitted, name, read_needs(false))?;
        let ingress = self.ingress().ok_or_else(|| forbidden_status("This process serves no pool replicas"))?;
        let read = rtdb_database::ReplicaRead::from_read_index(basis);
        let target = ingress.reader(name, admitted.principal(), admitted.origin(), read).await.map_err(pre)?;
        let ReaderTarget::Replica { attachment, hold } = target else {
            return Err(unavailable_status("The certified follower did not admit the read", RefusalEffect::NotApplied));
        };
        crate::protocol::database::admit(DatabaseId(attachment.database_id()), &basis.database_id()).map_err(read_index_refusal)?;
        let binding = Reading::Replica { attachment, read, name: name.to_owned(), signed_cut };
        let call = self.unbound(admitted, writer_epoch).bind_read(binding).map_err(pre)?;
        Ok((call, Held { _ingress: hold }))
    }

    /// The call, not yet bound to a database, under the admitted principal and the request's writer epoch.
    fn unbound(&self, admitted: &Admitted, writer_epoch: Option<u64>) -> Call<()> {
        Call::unbound(
            Arc::clone(&self.0.monotonic),
            Arc::clone(&self.0.wall),
            Arc::clone(admitted.principal()),
            admitted.cancellation().clone(),
            writer_epoch,
        )
    }


    /// Admits a database-routed call needing `needed` on the database named `name`: a capability must grant the right,
    /// and configured access must authorize it on the name (and, served from this node's catalog, read it). Through
    /// pool ingress the request must name its database and a capability must be of this pool.
    fn admit(&self, admitted: &Admitted, name: &str, needed: Right) -> Result<(), Status> {
        authorize(admitted, name, needed, false, self.ingress().map(|ingress| ingress.pool()))
    }

    /// Admits a call that opens the writer of the database named `name`, for what the call needs.
    fn admit_needs(&self, admitted: &Admitted, name: &str, needs: Needs) -> Result<(), Status> {
        authorize(admitted, name, right_of(needs.grant), needs.whole, self.ingress().map(|ingress| ingress.pool()))
    }

    /// The database this node's catalog serves under `name`, held for the call and checked attached. Behind pool ingress a
    /// missing attachment says only that the writer left this node, so the caller asks again.
    fn attachment(&self, admitted: &Admitted, name: &str, ingress: Option<Box<dyn Send + Sync>>) -> Result<(Arc<dyn ServingAttachment>, Held), Status> {
        let placed = ingress.is_some();
        let unavailable = || pre(if placed {
            Anomaly::from_code(
                rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable).code(),
                "The database is not attached on this node, retry",
            )
        } else {
            Anomaly::gone("The pool has no binding for this database")
        });
        let database = self.0.catalog.serving(name).map_err(|_| unavailable())?;
        database.placed().authorize_provisioned(admitted.principal().tenant_member()).map_err(|_| unavailable())?;
        let held = Held { _ingress: ingress };
        self.check(admitted, &database, RefusalEffect::NotApplied)?;
        Ok((database, held))
    }

    /// The call still serves `database`: its principal is still provisioned on it, a capability is unexpired, the call
    /// is live, and the catalog still attaches it.
    fn check(&self, admitted: &Admitted, database: &Arc<dyn ServingAttachment>, effect: RefusalEffect) -> Result<(), Status> {
        check_attachment(
            database.as_ref(), admitted.principal().tenant_member(), || {
                if let Some(capability) = admitted.principal().capability() {
                    capability.check(self.0.wall.now())?;
                }
                Ok(())
            },
            admitted.cancellation(), || self.0.catalog.require_current(database),
        )
            .map_err(|error| status_from_anomaly(error, effect))
    }

    /// Refuses an answer that is ready once the caller's account or chain no longer holds. A chain says nothing of the
    /// account behind it, so the account is asked for on its own.
    async fn check_account(&self, admitted: &Admitted, effect: RefusalEffect) -> Result<(), Status> {
        run(admitted, Renewed::once(admitted.principal(), self.0.wall.now()), effect).await?
            .map(drop).map_err(|error| status_from_anomaly(error, effect))
    }

    /// [`Self::check`] and [`Self::check_account`] before the answer to a write that its writer has: it stands or may stand.
    async fn check_handed(&self, admitted: &Admitted, database: &Arc<dyn ServingAttachment>) -> Result<(), WriteStatus> {
        let checked = async {
            self.check(admitted, database, RefusalEffect::NotApplied)?;
            self.check_account(admitted, RefusalEffect::NotApplied).await
        };
        checked.await.map_err(WriteStatus::unsettled)
    }

    fn check_read(&self, admitted: &Admitted, database: &Reading) -> Result<(), Status> {
        match database.catalog() {
            Some(database) => self.check(admitted, database, RefusalEffect::NotApplied),
            None => Ok(()),
        }
    }

    async fn check_replica_delivery(&self, admitted: &Admitted, database: &Reading) -> Result<(), Status> {
        if let Reading::Replica { attachment, name, .. } = database {
            let ingress = self.ingress().ok_or_else(|| forbidden_status("This process serves no pool replicas"))?;
            run(admitted, ingress.recheck_certified_read(name, DatabaseId(attachment.database_id()), admitted.principal()),
                RefusalEffect::NotApplied).await?.map_err(pre)?;
        }
        Ok(())
    }

    /// Routes a caller-bounded read or a read using the writer's catalog path.
    /// Through pool ingress, a caller-bounded read may use a followed handle here or be relayed to a follower.
    async fn reader(
        &self, admitted: &Admitted, name: &str, writer_epoch: Option<u64>, at: ReadCut,
    ) -> Result<Placed<ReadCall>, Status> {
        let (exact, at_least) = match at {
            ReadCut::Exact(position) => (Some(position), None),
            ReadCut::AtLeast(position) => (None, Some(position)),
            ReadCut::Head | ReadCut::Speculative => (None, None),
        };
        let ReadConsistency::Bounded(read) = ReadConsistency::of(writer_epoch, exact, at_least) else {
            return self.at_writer(admitted, name, writer_epoch).await;
        };
        self.admit_needs(admitted, name, read_needs(false))?;
        let (database, held) = match self.ingress() {
            Some(ingress) => match ingress.reader(name, admitted.principal(), admitted.origin(), read).await.map_err(pre)? {
                ReaderTarget::Replica { attachment, hold } => (
                    Reading::Replica { attachment, read, name: name.to_owned(), signed_cut: None }, Held { _ingress: hold },
                ),
                ReaderTarget::Peer(peer) => return Ok(Placed::Peer(peer)),
            },
            None => {
                let (database, held) = self.attachment(admitted, name, None)?;
                (Reading::Catalog(database), held)
            }
        };
        let call = self.unbound(admitted, writer_epoch).bind_read(database).map_err(pre)?;
        Ok(Placed::Here(call, held))
    }

    /// The catalog attachment on which the writer of `name` applies: on the writer's node through pool ingress (this one,
    /// or relayed), woken as `needs` says; otherwise on this node.
    async fn open_writer(
        &self, admitted: &Admitted, name: &str, writer_epoch: Option<u64>, needs: Needs,
    ) -> Result<Placed<Arc<dyn ServingAttachment>>, Status> {
        self.admit_needs(admitted, name, needs)?;
        let (database, held) = match self.ingress() {
            Some(ingress) => {
                let mut target = ingress.writer(name, admitted.principal(), admitted.origin(), needs.opens).await;
                let again = target.as_ref().err().and_then(|error| reopens(
                    needs, error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Suspended)), writer_epoch.is_some(),
                ));
                if let Some(purpose) = again {
                    target = ingress.writer(name, admitted.principal(), admitted.origin(), purpose).await;
                }
                match target.map_err(pre)? {
                    WriterTarget::Local { catalog, hold } => self.attachment(admitted, &catalog, Some(hold))?,
                    WriterTarget::Peer(peer) => return Ok(Placed::Peer(peer)),
                }
            }
            None => self.attachment(admitted, name, None)?,
        };
        Ok(Placed::Here(database, held))
    }

    /// Where a writer call runs, opened as `call` needs.
    async fn writer(
        &self, admitted: &Admitted, name: &str, writer_epoch: Option<u64>, call: WriterVerb,
    ) -> Result<Placed<WriteCall>, Status> {
        Ok(match self.open_writer(admitted, name, writer_epoch, needs(call)).await? {
            Placed::Here(database, held) => Placed::Here(self.unbound(admitted, writer_epoch).bind_writer(database, call).map_err(pre)?, held),
            Placed::Peer(peer) => Placed::Peer(peer),
        })
    }

    /// The directory backend bound to the call's principal and writer epoch.
    /// The authenticated stable actor that owns the admitted principal's fence lineages. A catalog-only node keeps no
    /// fence lineages, and a principal without a stable actor owns none.
    fn fence_actor(&self, admitted: &Admitted) -> Option<rtdb_typed::fence::FenceActor> {
        match &self.0.routes {
            DataRoutes::Pool(pool) => pool.heads.fence_actor(admitted.principal()).ok(),
            DataRoutes::Catalog => None,
        }
    }

    fn heads(&self, admitted: &Admitted, writer_epoch: Option<u64>) -> Result<BoundHeads, Status> {
        match &self.0.routes {
            DataRoutes::Pool(pool) => Ok(pool.heads.bind(Arc::clone(admitted.principal()), writer_epoch)),
            DataRoutes::Catalog => Err(unsupported_status("data.directory", "Data directory reads are not served on this listener")),
        }
    }

    fn fence_lineage(&self, admitted: &Admitted) -> Result<BoundFenceLineage, Status> {
        match &self.0.routes {
            DataRoutes::Pool(pool) => Ok(pool.heads.bind_fence_lineage(Arc::clone(admitted.principal()))),
            DataRoutes::Catalog => Err(unsupported_status("data.directory", "Fence lineages are not served on this listener")),
        }
    }

    async fn read(&self, request: Request<proto::ReadRequest>) -> Result<Response<Replies<proto::ReadReply>>, Status> {
        let report = ReadReport::from(request.get_ref().report_work);
        let continues = rtdb_adapter_api::typed::continues(&request.get_ref().queries);
        self.read_with_report(request, &report).await
            .map_err(|error| continuation::told_status(Verb::Read, continues, read_status(error, &report)))
    }

    // One admission per ingress read, including a relay or family scan. Keep it
    // through the last yield even when the inner stream has already finished.
    fn read_replies(
        replies: Replies<proto::ReadReply>, controls: RequestControls, charged: Arc<MemoryReservation>,
        report: ReadReport, continues: bool,
    ) -> Replies<proto::ReadReply> {
        Box::pin(async_stream::try_stream! {
            let _admission = (controls, charged);
            let mut replies = replies;
            use proto::read_reply::Outcome;
            while let Some(reply) = replies.next().await {
                let mut reply = reply.map_err(|error| continuation::told_status(Verb::Read, continues, read_status(error, &report)))?;
                if let Some(Outcome::Refusal(refusal)) = reply.outcome {
                    reply.outcome = Some(Outcome::Refusal(continuation::told(Verb::Read, continues, refusal)));
                }
                // Opening reads acquire the upper clock witness after the adapter
                // has sealed its answers. Charge the actual outgoing projection.
                if let Some(Outcome::Page(page)) = reply.outcome {
                    match crate::protocol::pages::bounded_read_page(page, MAX_MESSAGE_BYTES as u64) {
                        Ok(page) => reply.outcome = Some(Outcome::Page(page)),
                        Err(reason) => {
                            reply.outcome = Some(Outcome::Refusal(verbs::read_refusal_with_work(Verb::Read, reason, &report)));
                            yield reply;
                            break;
                        }
                    }
                }
                yield reply;
            }
        })
    }

    async fn read_with_report(
        &self, request: Request<proto::ReadRequest>, report: &ReadReport,
    ) -> Result<Response<Replies<proto::ReadReply>>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let controls = self.admit_controls(&admitted, request.metadata(), true)?;
        let deadline = controls.deadline;
        if admitted.principal().reader_scope(&request.get_ref().database) != ScopeFilter::Unrestricted {
            return Err(unsupported_status(rtdb_principal::ROW_VISIBILITY, "Typed reads require unrestricted row visibility"));
        }
        let egress = rtdb_grpc::router::require_egress(request.extensions())?.clone();
        let (request_metadata, _, mut body) = request.into_parts();
        let continues = rtdb_adapter_api::typed::continues(&body.queries);
        body.check_bytes(body.encoded_len())?;
        let resume_bytes = body.resume_bytes();
        let bytes = read_reservation(read_request_bytes(&mut body), resume_bytes)?;
        let charged = charge(admitted.memory(), bytes, 1)?;
        let response = self.route_read(admitted, request_metadata, body, egress, report, deadline).await?;
        Ok(response.map(|replies| Self::read_replies(replies, controls, charged, report.clone(), continues)))
    }

    async fn route_read(
        &self, admitted: Admitted, request_metadata: MetadataMap, body: proto::ReadRequest,
        egress: Arc<StreamEgress>, report: &ReadReport, deadline: Option<Tick>,
    ) -> Result<Response<Replies<proto::ReadReply>>, Status> {
        use call_step::{Ceiling, Handoff, opening_ceiling, read_handoff};
        if body.queries.iter().any(|query| matches!(query.shape, Some(proto::query::Shape::FamilySubjects(_)))) {
            return run_until(
                &admitted, self.0.monotonic.as_ref(), deadline,
                self.family_subject_read(admitted.clone(), request_metadata, body, egress, report, None, deadline),
                RefusalEffect::NotApplied,
            ).await?;
        }
        let mut request = DecodedRead::try_from(&body)?;
        let opening = service_step::is_opening_head_read(body.queries.is_empty(), request.at == ReadAt::Head, request.describes);
        if let Some(remaining) = remaining_deadline(self.0.monotonic.as_ref(), deadline, RefusalEffect::NotApplied)? {
            request.wait = request.wait.min(remaining);
        }
        request.work = report.clone();
        let read_index = peer_read_index(admitted.origin().relayed, &request_metadata, &request)?;
        let seat = read_seat(request.at.into(), request.writer_epoch.is_some(), request.describes || request.records_all_place_series());
        let eligible = seat == ReadSeat::Certified;
        let route = ReadRoute {
            name: &request.name, database: request.database, writer_epoch: request.writer_epoch, at: request.at.into(), seat,
            want_signed_cut: request.signed_cut.is_some(), index: read_index,
        };
        let (reading, held) = match self.place_read(&admitted, &request_metadata, route).await? {
            ReadPlaced::Here(reading, held) => (reading, held),
            ReadPlaced::Peer(peer, index) =>
                return self.relay_read(admitted, &egress, peer, request_metadata, body, request.at.into(), index, report.clone(), deadline).await,
        };
        let database = reading.database().clone();
        let bound = reading.database_id();
        if rtdb_effects::buggify!("adapter_server.data.yield_before_read", 100_000) {
            rtdb_effects::yield_now().await;
        }
        // The verb yields one checked page per reply. Its custody view goes to the same reply.
        let delivery = Arc::new(Mutex::new(None));
        let published_delivery = Arc::clone(&delivery);
        let scoped = reading.writer_epoch.is_some();
        let trace_page = |service: &DataService, database: &Reading, reply: &proto::ReadReply| {
            if let Some(proto::read_reply::Outcome::Page(page)) = &reply.outcome
                && let Some(cut) = &page.cut
            {
                let route = match database {
                    Reading::Catalog(_) => "catalog",
                    Reading::Replica { read, .. } => match read.cut() {
                        rtdb_database::ReplicaCut::Certified(_) => "certified",
                        rtdb_database::ReplicaCut::Exact(_) => "exact",
                        rtdb_database::ReplicaCut::AtLeast(_) => "at_least",
                    },
                };
                tracing::debug!(node = ?service.ingress().and_then(|ingress| ingress.serving_node()),
                    route, position = ?cut.position, "RTDB read page handed to transport");
            }
        };
        let reading = Arc::new(reading);
        let release = Arc::clone(&reading);
        let epoch_status = Arc::new(Mutex::new(None::<Status>));
        let published_epoch_status = Arc::clone(&epoch_status);
        let mut replies = Box::pin(verbs::read(
            bound,
            move |request| async move {
                let read = match reading.checked_read_outcome(request).await {
                    Ok(read) => read,
                    Err(super::adapter::CheckedReadFailure::Reason(reason)) => return Err(reason),
                    Err(super::adapter::CheckedReadFailure::EpochMismatch(mismatch)) => {
                        *published_epoch_status.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(status_from_refusal(
                            settled_refusal(Reason::EpochMismatch(mismatch.clone())),
                            "The structural epochs at the read's cut differ from its expectation",
                        ));
                        return Err(Reason::EpochMismatch(mismatch));
                    }
                    Err(super::adapter::CheckedReadFailure::EpochRefused { cut, refusal }) => {
                        let status = if refusal.is(&rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::CutRetired)) {
                            status_from_refusal(
                                settled_refusal(Reason::CutRetired(proto::refusal::CutRetired { cut: Some(cut) })),
                                refusal.message.unwrap_or_else(|| "The structural epoch history no longer reaches back to this cut".into()),
                            )
                        } else {
                            pre(refusal)
                        };
                        *published_epoch_status.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(status);
                        return Err(Reason::Unavailable(proto::Empty {}));
                    }
                };
                let view = read.delivery;
                // Only a page that passed its final scope check publishes the view that fences its delivery.
                let chunks = read.chunks.inspect(move |page| {
                    if page.is_ok() {
                        *published_delivery.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::clone(&view));
                    }
                });
                Ok(Box::pin(chunks) as ReadStream)
            },
            request,
        )?);
        let mut first = next_until(&admitted, self.0.monotonic.as_ref(), deadline, &mut replies, RefusalEffect::NotApplied).await?
            .ok_or_else(|| internal_status("Missing adapter read reply", RefusalEffect::NotApplied))?;
        if let Some(status) = epoch_status.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() {
            return Err(status);
        }
        let first_view = delivery.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
        let (announced, first_grant) = match read_handoff(first_view.as_ref(), read_reply_kind(&first)) {
            Handoff::Grant(view) => {
                let grant = read_grant(&admitted, view.as_ref()).await?;
                (self.announce_page(&admitted, &release, &grant).await?, Some(grant))
            }
            Handoff::Refusal => (self.announce_refusal(&admitted, &release).await?, None),
            Handoff::Fault => return Err(ungranted()),
        };
        let mut metadata = MetadataMap::new();
        announced.attach(&mut metadata)?;
        if let Some(proto::read_reply::Outcome::Page(page)) = &mut first.outcome {
            // Reuse the origin round, never a hop's elapsed-time estimate or
            // delivery deadline. A direct read can still serve without a
            // keeper round, but cannot arm a closure in that case.
            match opening_ceiling(opening, announced.ceiling_us()) {
                Ceiling::Skip => {}
                Ceiling::Announced(hi) => page.witnessed_hi_micros = Some(hi),
                Ceiling::Sample => page.witnessed_hi_micros = run_until(
                    &admitted, self.0.monotonic.as_ref(), deadline,
                    database.serving().keeper_round(), RefusalEffect::NotApplied,
                ).await?.ok().map(|(_, ceiling)| ceiling),
            }
        }
        let service = self.clone();
        let replies: Replies<proto::ReadReply> = Box::pin(async_stream::try_stream! {
            let _held = held;
            if let Some(grant) = first_grant {
                service.release_page(&admitted, &release, &egress, grant, &announced).await?;
                // With zero followers the serving writer must still publish
                // demand. Certified pages counted at ReadIndex never enter here.
                if service_step::counts_writer_certified_demand(eligible, database.catalog().is_some(), service.read_indexes().is_some())
                    && let Some(routing) = service.read_indexes()
                {
                    routing.count_certified(bound, service.0.monotonic.now());
                }
            } else if !scoped {
                service.check_serving(&admitted, &release).await?;
            }
            trace_page(&service, &database, &first);
            yield first;
            while let Some(reply) = next_until(&admitted, service.0.monotonic.as_ref(), deadline, &mut replies, RefusalEffect::NotApplied).await? {
                if rtdb_effects::buggify!("adapter_server.data.yield_between_pages", 100_000) {
                    rtdb_effects::yield_now().await;
                }
                let view = delivery.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
                match read_handoff(view, read_reply_kind(&reply)) {
                    Handoff::Grant(view) => {
                        let grant = read_grant(&admitted, view.as_ref()).await?;
                        service.release_page(&admitted, &release, &egress, grant, &announced).await?;
                        trace_page(&service, &database, &reply);
                    }
                    Handoff::Refusal => service.check_replica_delivery(&admitted, &database).await?,
                    Handoff::Fault => Err(ungranted())?,
                }
                yield reply;
            }
        });
        let mut response = Response::new(replies);
        *response.metadata_mut() = metadata;
        Ok(response)
    }

    async fn plan_join_order(
        &self,
        request: Request<proto::PlanJoinOrderRequest>,
    ) -> Result<Response<proto::PlanJoinOrderReply>, Status> {
        let report = ReadReport::default();
        self.plan_join_order_with_report(request, &report)
            .await
            .map_err(|error| read_status(error, &report))
    }

    async fn plan_join_order_with_report(
        &self,
        request: Request<proto::PlanJoinOrderRequest>,
        report: &ReadReport,
    ) -> Result<Response<proto::PlanJoinOrderReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let controls = self.admit_controls(&admitted, request.metadata(), true)?;
        let deadline = controls.deadline;
        require_unrestricted_plan_visibility(admitted.principal(), &request.get_ref().database)?;
        let egress = rtdb_grpc::router::require_egress(request.extensions())?.clone();
        let (request_metadata, _, body) = request.into_parts();
        let (decoded, _charged) = decode_plan_join_order_request(&admitted, &body)?;
        let read_index = peer_plan_read_index(admitted.origin().relayed, &request_metadata, &decoded)?;
        let seat = read_seat(decoded.at.into(), decoded.writer_epoch.is_some(), false);
        let eligible = seat == ReadSeat::Certified;
        let route = ReadRoute {
            name: &decoded.name, database: Some(decoded.database), writer_epoch: decoded.writer_epoch, at: decoded.at.into(), seat,
            want_signed_cut: false, index: read_index,
        };
        let (call, _held) = match self.place_read(&admitted, &request_metadata, route).await? {
            ReadPlaced::Here(call, held) => (call, held),
            ReadPlaced::Peer(peer, index) =>
                return self.relay_plan_join_order(admitted, &egress, peer, request_metadata, body, decoded.at.into(), index, report, deadline).await,
        };
        let planned = match self.execute_plan_join_order(&admitted, &call, &decoded, report, deadline).await? {
            Ok(planned) => planned,
            Err(reason) => return self.plan_join_order_refusal(&admitted, &call, decoded.database, reason, report).await,
        };
        self.finish_plan_join_order(admitted, call, egress, &decoded, planned, eligible).await
    }

    async fn execute_plan_join_order(
        &self, admitted: &Admitted, call: &ReadCall, decoded: &DecodedPlanJoinOrder, report: &ReadReport, deadline: Option<Tick>,
    ) -> Result<Result<super::adapter::PlannedJoinOrder, Reason>, Status> {
        match crate::protocol::database::admit(call.database_id(), &decoded.database.0) {
            Ok(()) => run_until(admitted, self.0.monotonic.as_ref(), deadline, call.plan_join_order(decoded, report), RefusalEffect::NotApplied).await,
            Err(rebound) => Ok(Err(rebound)),
        }
    }

    async fn plan_join_order_refusal(
        &self, admitted: &Admitted, call: &ReadCall, database: DatabaseId, reason: Reason, report: &ReadReport,
    ) -> Result<Response<proto::PlanJoinOrderReply>, Status> {
        if call.writer_epoch.is_none() {
            self.check_serving(admitted, call).await?;
        }
        let refusal = build_plan_join_order_refusal(reason, report);
        let mut response = Response::new(proto::PlanJoinOrderReply {
            database_id: to_wire(database),
            outcome: Some(proto::plan_join_order_reply::Outcome::Refusal(refusal)),
        });
        self.announce_refusal(admitted, call).await?.attach(response.metadata_mut())?;
        Ok(response)
    }

    async fn finish_plan_join_order(
        &self, admitted: Admitted, call: ReadCall, egress: Arc<StreamEgress>, decoded: &DecodedPlanJoinOrder,
        planned: super::adapter::PlannedJoinOrder, eligible: bool,
    ) -> Result<Response<proto::PlanJoinOrderReply>, Status> {
        let bound = call.database_id();
        let database = call.database().clone();
        let position = planned.cut.basis.position();
        let may_leave_ok = may_leave(decoded.at.into(), PageCut { position, speculative: None, proven: false });
        if !service_step::planned_cut_valid(planned.cut.basis.database_id() == bound.0, may_leave_ok) {
            return Err(internal_status("adapter join-order planner answered at an incompatible cut", RefusalEffect::NotApplied));
        }
        let mut response = build_plan_join_order_response(bound, decoded, &planned)?;
        let grant = read_grant(&admitted, planned.delivery.as_ref()).await?;
        let announced = self.announce_page(&admitted, &call, &grant).await?;
        announced.attach(response.metadata_mut())?;
        self.release_page(&admitted, &call, &egress, grant, &announced).await?;
        if service_step::counts_writer_certified_demand(eligible, database.catalog().is_some(), self.read_indexes().is_some())
            && let Some(routing) = self.read_indexes()
        {
            routing.count_certified(bound, self.0.monotonic.now());
        }
        Ok(response)
    }

    /// Relays a join-order plan request to its serving peer and installs that peer's delivery cutoff.
    #[allow(clippy::too_many_arguments)]
    async fn relay_plan_join_order(
        &self,
        admitted: Admitted,
        egress: &StreamEgress,
        peer: CellChannel,
        metadata: MetadataMap,
        body: proto::PlanJoinOrderRequest,
        asked: ReadCut,
        index: Option<CertifiedCut>,
        report: &ReadReport,
        deadline: Option<Tick>,
    ) -> Result<Response<proto::PlanJoinOrderReply>, Status> {
        let session = peer
            .read_relay(self.ingress().ok_or_else(relay_read_deadline)?.pool())
            .map_err(pre)?;
        let mut client = relay_to_peer(peer).await?;
        let certified = index.as_ref().map(|index| index.basis);
        let request = prepare_relayed_plan_request(&metadata, body, self.0.monotonic.as_ref(), deadline, index)?;
        let anchor = RelayAnchor::sample(&self.0.monotonic);
        let mut reply = relayed_reply(
            run_until(&admitted, self.0.monotonic.as_ref(), deadline, client.plan_join_order(request), RefusalEffect::NotApplied).await,
            RefusalEffect::NotApplied,
        )?;
        match &reply.get_ref().outcome {
            Some(proto::plan_join_order_reply::Outcome::Plan(answer)) => {
                observe_wire_edep(report, answer.admitted_edep())?;
                let position = plan_answer_position(answer)?;
                check_relayed_page(asked, certified.as_ref(), answer.cut.as_ref(), PageCut { position, speculative: None, proven: false })?;
            }
            Some(proto::plan_join_order_reply::Outcome::Refusal(refusal)) => observe_refusal_edep_and_owners(report, refusal)?,
            None => return Err(internal_status("Missing plan join order reply outcome", RefusalEffect::NotApplied)),
        }
        self.admit_unary_relay_witness(&admitted, &session, egress, &anchor, reply.metadata_mut())?;
        Ok(reply)
    }

    fn admit_unary_relay_witness(
        &self, admitted: &Admitted, session: &RelaySession, egress: &StreamEgress, anchor: &RelayAnchor, metadata: &mut MetadataMap,
    ) -> Result<(), Status> {
        let witness = relay_witness(metadata).ok_or_else(relay_read_deadline)?;
        let checked = RelayAnswer::new(session, witness, anchor, &self.0.monotonic)
            .and_then(|answer| answer.admit(egress));
        let send = service_step::unary_delivery(admitted.routed_delivery(), checked).map_err(|_| relay_read_deadline())?;
        metadata.remove(GATEWAY_RELAY_WITNESS_HEADER);
        if let Some(witness) = send {
            set_relay_witness(metadata, &witness)?;
        }
        Ok(())
    }

    /// Where a change feed or a linearizable read runs: where the database's writer applies, so a feed's head advances
    /// with each commit and a head read sees every commit acknowledged before it. Through pool ingress that is the
    /// writer's node, this one (woken for serving) or relayed; otherwise this node's catalog attachment. The caller's
    /// credentials must grant Read on the database: a feed's opener authorises only that, and is bound under no writer
    /// epoch; a read is bound under its own. The call holds its database while open. No replica serves it.
    async fn at_writer(&self, admitted: &Admitted, name: &str, writer_epoch: Option<u64>) -> Result<Placed<ReadCall>, Status> {
        self.at_writer_for(admitted, name, writer_epoch, false).await
    }

    async fn at_writer_for(
        &self, admitted: &Admitted, name: &str, writer_epoch: Option<u64>, speculative: bool,
    ) -> Result<Placed<ReadCall>, Status> {
        Ok(match self.open_writer(admitted, name, writer_epoch, read_needs(speculative)).await? {
            Placed::Here(database, held) =>
                Placed::Here(self.unbound(admitted, writer_epoch).bind_read(Reading::Catalog(database)).map_err(pre)?, held),
            Placed::Peer(peer) => Placed::Peer(peer),
        })
    }

    /// The change feed's call is live and the catalog still attaches its database. The opener's own credentials are not
    /// checked again: they authorise only the open, and each interest's page is checked under its own authority.
    fn check_feed(&self, admitted: &Admitted, database: &Reading) -> Result<(), Status> {
        if admitted.cancellation().is_cancelled() {
            return Err(cancelled_status(RefusalEffect::NotApplied));
        }
        match database.catalog() {
            Some(database) => self.0.catalog.require_current(database).map_err(|_| unavailable_status(
                "Database attachment changed during the request", RefusalEffect::NotApplied,
            )),
            None => Ok(()),
        }
    }

    /// One typed change feed. Its first command, authorised by the stream's own credentials alone, opens it on its
    /// database; each later command registers, renews or unregisters one interest in the feed's persistent interest
    /// index, each under its own authority, charged to the call's memory. Every reply is re-checked against the feed's
    /// attachment before it leaves.
    async fn changes(&self, request: Request<Streaming<proto::ChangesCommand>>) -> Result<Response<Replies<proto::ChangesReply>>, Status> {
        self.require_features(request.metadata())?;
        use proto::changes_command::Command;
        let admitted = Admitted::of(&request)?;
        let controls = self.admit_controls(&admitted, request.metadata(), false)?;
        let deadline = controls.deadline;
        let origin = admitted.origin();
        let (metadata, _, mut commands) = request.into_parts();
        let Some(first) = run_until(&admitted, self.0.monotonic.as_ref(), deadline, commands.message(), RefusalEffect::NotApplied).await?
            .map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?
        else {
            require_owner_scope(origin.authorized_pool.is_some(), false)?;
            return Ok(Response::new(futures::stream::empty().boxed()));
        };
        require_owner_scope(origin.authorized_pool.is_some(),
            matches!(first.command.as_ref(), Some(Command::Open(open)) if open.owner_scope.is_some()))?;
        let Some(Command::Open(open)) = first.command.as_ref() else {
            return Err(invalid_request_status("A change feed is opened by its first command"));
        };
        crate::protocol::change_feed::require_feed_visibility(&admitted.principal().reader_scope(&open.database))
            .map_err(|reason| owner_feed_refusal(reason, "Changes requires unrestricted row visibility"))?;
        if pin_needs_write(open.owner_scope.is_some(), open.cursor_pin_id) {
            self.admit_needs(&admitted, &open.database, needs(WriterVerb::PinFeed))?;
        }
        let _charged = charge(admitted.memory(), first.encoded_len(), 32)?;
        let open = DecodedChangesOpen::try_from(open)?;
        if let Some(scope) = &open.owner_scope {
            let DataRoutes::Pool(routes) = &self.0.routes else {
                return Err(forbidden_status("An owner-scoped feed requires a data pool"));
            };
            let authorized_pool = origin.authorized_pool.as_ref().map_or_else(|| routes.ingress.pool(), |pool| pool.as_str());
            let owner = OwnerFeedOpen {
                database: open.database, name: Some(&open.name), after: open.starting.position,
                scope: scope.clone(), pin_id: open.pin_id,
            };
            let port = run(&admitted, OwnerFeedPort::open(Arc::clone(&routes.heads), owner, authorized_pool,
                Arc::clone(admitted.principal()), origin.clone(), self.0.chains.clone()), RefusalEffect::NotApplied).await?
                .map_err(|reason| owner_feed_refusal(reason, "Changes owner scope refused"))?;
            let replies = self.finish_owner_scoped_changes(admitted, open, port, commands, deadline)?;
            return Ok(Response::new(replies));
        }
        let (call, held) = match self.at_writer(&admitted, &open.name, None).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => return self.relay_changes(admitted, peer, metadata, first, commands, deadline).await,
        };
        self.serve_writer_changes(admitted, call, held, &first, open, commands, deadline).await
    }

    fn finish_owner_scoped_changes(
        &self, admitted: Admitted, open: DecodedChangesOpen, port: OwnerFeedPort,
        commands: Streaming<proto::ChangesCommand>, deadline: Option<Tick>,
    ) -> Result<Replies<proto::ChangesReply>, Status> {
        let commands = commands.map(|command| command.map_err(|error| status_from_external(error, RefusalEffect::NotApplied)));
        let memory = crate::protocol::change_feed::change_feed_memory(admitted.memory());
        let witness = self.feed_witness(&admitted, || self.0.catalog.serving_database(open.database.0)
            .map(|attachment| Arc::new(attachment) as Arc<dyn Serves>))?;
        let mut replies = released_feed(verbs::change_feed(open.database, open, Arc::new(port), commands, memory),
            Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall), witness);
        let monotonic = Arc::clone(&self.0.monotonic);
        let replies: Replies<proto::ChangesReply> = Box::pin(async_stream::try_stream! {
            while let Some(reply) = next_until(&admitted, monotonic.as_ref(), deadline, &mut replies, RefusalEffect::NotApplied).await? {
                let _charged = charge(admitted.memory(), reply.encoded_len(), 1)?;
                yield reply;
            }
        });
        Ok(replies)
    }

    #[allow(clippy::too_many_arguments)]
    async fn serve_writer_changes(
        &self, admitted: Admitted, call: ReadCall, held: Held, first: &proto::ChangesCommand, open: DecodedChangesOpen,
        commands: Streaming<proto::ChangesCommand>, deadline: Option<Tick>,
    ) -> Result<Response<Replies<proto::ChangesReply>>, Status> {
        let pool = self.ingress().map(|ingress| ingress.pool().to_owned());
        let floors = match &self.0.routes {
            DataRoutes::Pool(routes) => Some((Arc::clone(&routes.heads), to_wire(open.database))),
            DataRoutes::Catalog => None,
        };
        let mut port = FeedPort::new(call, self.0.chains.clone(), admitted.origin(), pool, floors);
        let bound = port.database_id();
        let pin = pin_asked(first);
        bind_changes_pin(&admitted, &mut port, bound, &open).await?;
        let reading = port.database().clone();
        let commands = commands.map(|command| command.map_err(|error| status_from_external(error, RefusalEffect::NotApplied)));
        let memory = crate::protocol::change_feed::change_feed_memory(admitted.memory());
        let witness = self.feed_witness(&admitted, || Some(Arc::new(reading.clone()) as Arc<dyn Serves>))?;
        let mut replies = released_feed(verbs::change_feed(bound, open, Arc::new(port), commands, memory),
            Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall), witness);
        let service = self.clone();
        let replies: Replies<proto::ChangesReply> = Box::pin(async_stream::try_stream! {
            let _held = held;
            while let Some(reply) = next_until(&admitted, service.0.monotonic.as_ref(), deadline, &mut replies, RefusalEffect::NotApplied).await? {
                let _charged = charge(admitted.memory(), reply.encoded_len(), 1)?;
                service.check_feed(&admitted, &reading)?;
                yield reply;
            }
        });
        Ok(Response::new(replies.map(move |reply| reply.map_err(|error| feed_status(pin, error))).boxed()))
    }

    /// The witness a feed served here carries: none unless the caller routes its answers, else a fresh keeper round of
    /// the database `origin` names for every frame. A routed feed whose database is not served here has no keeper
    /// witness to carry and is refused.
    fn feed_witness(
        &self, admitted: &Admitted, origin: impl FnOnce() -> Option<Arc<dyn Serves>>,
    ) -> Result<FeedWitness, Status> {
        let origin = if admitted.routed_delivery() { origin() } else { None };
        match (service_step::feed_witness_mode(admitted.routed_delivery(), origin.is_some()), origin) {
            (service_step::FeedWitnessMode::Unrouted, _) => Ok(FeedWitness::Unrouted),
            (service_step::FeedWitnessMode::Origin, Some(origin)) => Ok(FeedWitness::Origin(origin)),
            _ => Err(relay_read_deadline()),
        }
    }

    /// Relays a change feed to the writer's node: the open read ahead first, then each command as it arrives.
    async fn relay_changes(
        &self, admitted: Admitted, peer: CellChannel, metadata: MetadataMap, first: proto::ChangesCommand,
        commands: Streaming<proto::ChangesCommand>, deadline: Option<Tick>,
    ) -> Result<Response<Replies<proto::ChangesReply>>, Status> {
        let session = peer.relay_member(self.ingress().ok_or_else(relay_read_deadline)?.pool()).map_err(pre)?;
        let mut client = relay_to_peer(peer).await?;
        let pin = pin_asked(&first);
        let effect = feed_effect(pin, &Reason::Unavailable(proto::Empty {}));
        let (rest, mut failed) = forwarded_commands(commands);
        let forwarded = futures::stream::once(std::future::ready(first)).chain(rest);
        let mut request = relayed_with_deadline(&metadata, forwarded, self.0.monotonic.as_ref(), deadline, RefusalEffect::NotApplied)?;
        request.metadata_mut().insert(GATEWAY_RELAY_WITNESS_HEADER, tonic::metadata::MetadataValue::from_static("forward"));
        let anchor = RelayAnchor::sample(&self.0.monotonic);
        let mut replies = relayed_reply(run_until(&admitted, self.0.monotonic.as_ref(), deadline, client.changes(request), effect).await, effect)?.into_inner();
        let routed = admitted.routed_delivery();
        let monotonic = Arc::clone(&self.0.monotonic);
        let replies = async_stream::try_stream! {
            while let Some(reply) = next_until(&admitted, monotonic.as_ref(), deadline, &mut replies, effect).await? {
                yield reply;
            }
            if let Ok(error) = failed.try_recv() {
                Err(status_from_external(error, effect))?;
            }
        };
        let released = relayed_feed(Box::pin(replies), session, anchor,
            Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall), routed);
        Ok(Response::new(released.map(move |reply| reply.map_err(|error| feed_status(pin, error))).boxed()))
    }

    /// Relays a read to its serving peer and installs that peer's delivery cutoff before forwarding pages.
    #[allow(clippy::too_many_arguments)]
    async fn relay_read(
        &self, admitted: Admitted, egress: &StreamEgress, peer: CellChannel, metadata: MetadataMap,
        body: proto::ReadRequest, asked: ReadCut, index: Option<CertifiedCut>, report: ReadReport, deadline: Option<Tick>,
    ) -> Result<Response<Replies<proto::ReadReply>>, Status> {
        let session = peer.read_relay(self.ingress().ok_or_else(relay_read_deadline)?.pool()).map_err(pre)?;
        let mut client = relay_to_peer(peer).await?;
        let certified = index.as_ref().map(|index| index.basis);
        let mut request = relayed_with_deadline(&metadata, body, self.0.monotonic.as_ref(), deadline, RefusalEffect::NotApplied)?;
        if let Some(CertifiedCut { basis, signed_cut }) = index {
            request.metadata_mut().insert_bin(READ_INDEX_HEADER, tonic::metadata::MetadataValue::from_bytes(&basis.to_bytes()));
            if let Some(signed) = signed_cut {
                request.metadata_mut().insert_bin(READ_INDEX_SIGNED_CUT_HEADER, crate::protocol::decode::data::with_scratch(|bytes| {
                    signed.encode_raw(bytes);
                    tonic::metadata::MetadataValue::from_bytes(bytes)
                }));
            }
        }
        request.metadata_mut().insert(GATEWAY_RELAY_WITNESS_HEADER, tonic::metadata::MetadataValue::from_static("forward"));
        let anchor = RelayAnchor::sample(&self.0.monotonic);
        let replies = run_until(&admitted, self.0.monotonic.as_ref(), deadline, client.read(request), RefusalEffect::NotApplied).await?
            .map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?;
        let wire_witness = if replies.metadata().contains_key(GATEWAY_RELAY_WITNESS_HEADER) {
            let witness = relay_witness(replies.metadata()).ok_or_else(relay_read_deadline)?;
            let answer = RelayAnswer::new(&session, witness, &anchor, &self.0.monotonic).ok_or_else(relay_read_deadline)?;
            Some(answer.admit(egress).ok_or_else(relay_read_deadline)?)
        } else {
            None
        };
        let mut replies = replies.into_inner();
        let fenced = wire_witness.is_some();
        let routed = admitted.routed_delivery();
        let monotonic = Arc::clone(&self.0.monotonic);
        let replies: Replies<proto::ReadReply> = Box::pin(async_stream::try_stream! {
            while let Some(reply) = next_until(&admitted, monotonic.as_ref(), deadline, &mut replies, RefusalEffect::NotApplied).await? {
                match &reply.outcome {
                    Some(proto::read_reply::Outcome::Page(page)) => {
                        crate::protocol::status::observe_read_edep(&report, page)?;
                        check_relayed_page(asked, certified.as_ref(), page.cut.as_ref(), verbs::data::page_cut(page)?)?;
                    }
                    Some(proto::read_reply::Outcome::Refusal(refusal)) => {
                        observe_refusal_edep_and_owners(&report, refusal)?;
                    }
                    None => Err(internal_status("Missing read reply outcome", RefusalEffect::NotApplied))?,
                }
                if matches!(leaves(fenced, read_reply_kind(&reply)), Leaves::Fault) {
                    Err(relay_read_deadline())?;
                }
                yield reply;
            }
        });
        let mut response = Response::new(replies);
        if service_step::relay_witness_forwards(routed, wire_witness.is_some())
            && let Some(witness) = wire_witness
        {
            set_relay_witness(response.metadata_mut(), &witness)?;
        }
        Ok(response)
    }

    async fn pin_feed(&self, request: Request<proto::PinFeedRequest>) -> Result<Response<proto::PinFeedReply>, WriteStatus> {
        let before = |status| WriteStatus::before(Verb::PinFeed, status);
        let request = self.unary_request(request, UnaryBudget::Message(32)).map_err(before)?;
        let body = &request.body;
        let route = WriterRoute { verb: WriterVerb::PinFeed, name: body.database.clone(), epoch: None };
        self.unary_write(
            request, route,
            move |call, body, _, _| async move {
                let bound = call.database_id();
                let request = DecodedPinFeed::try_from(&body).map_err(before)?;
                let held = verbs::pin_feed(bound, request, |request, settlement| call.pin_feed(request, settlement));
                let mut answered = held.await.map_err(|status| WriteStatus::of_handler(Verb::PinFeed, status))?;
                if let Some(proto::pin_feed_reply::Outcome::Recorded(cut)) = &answered.reply.outcome {
                    answered.reply.clock_bounds = call.clock_bounds_evidence(cut)
                        .map_err(|reason| WriteStatus::of_handler(Verb::PinFeed, status_from_refusal(
                            proto::Refusal::for_verb(Verb::PinFeed, reason, answered.handed_off),
                            "Pin feed clock bounds unavailable",
                        )))?;
                }
                Ok(answered.reply)
            },
            |mut client, request| async move { client.pin_feed(request).await },
        ).await
    }

    async fn release_feed_pin(&self, request: Request<proto::ReleaseFeedPinRequest>) -> Result<Response<proto::ReleaseFeedPinReply>, WriteStatus> {
        let before = |status| WriteStatus::before(Verb::ReleaseFeedPin, status);
        let request = self.unary_request(request, UnaryBudget::Message(32)).map_err(before)?;
        let body = &request.body;
        let route = WriterRoute { verb: WriterVerb::ReleaseFeedPin, name: body.database.clone(), epoch: None };
        self.unary_write(
            request, route,
            move |call, body, _, _| async move {
                let bound = call.database_id();
                let request = DecodedReleaseFeedPin::try_from(&body).map_err(before)?;
                let released = verbs::release_feed_pin(bound, request, |pin_id| call.release_feed_pin(pin_id));
                let answered = released.await.map_err(|status| WriteStatus::of_handler(Verb::ReleaseFeedPin, status))?;
                Ok(answered.reply)
            },
            |mut client, request| async move { client.release_feed_pin(request).await },
        ).await
    }

    /// The bound database's pin register, read at its serving writer like the pins it counts.
    async fn read_pin_register(&self, request: Request<proto::ReadPinRegisterRequest>) -> Result<Response<proto::ReadPinRegisterReply>, Status> {
        let request = self.unary_request(request, UnaryBudget::Message(32))?;
        let body = &request.body;
        let route = WriterRoute { verb: WriterVerb::ReadPinRegister, name: body.database.clone(), epoch: None };
        self.unary_writer_write(
            request, route,
            move |call, body, _, _| async move {
                let bound = call.database_id();
                verbs::read_pin_register(bound, &body, |accounts| call.pin_register(accounts, &body.accounts)).await
            },
            |mut client, request| async move { client.read_pin_register(request).await },
        ).await
    }

    async fn handoff(&self, request: Request<proto::HandoffRequest>) -> Result<Response<proto::HandoffReply>, WriteStatus> {
        let before = |status| WriteStatus::before(Verb::Handoff, status);
        let request = self.unary_request(request, UnaryBudget::Message(32)).map_err(before)?;
        let body = &request.body;
        let route = WriterRoute { verb: WriterVerb::Handoff, name: body.database.clone(), epoch: None };
        self.unary_write(
            request, route,
            move |call, body, _, _| async move {
                let bound = call.database_id();
                let successor = match &self.0.routes {
                    DataRoutes::Pool(pool) => pool.successor.as_deref(),
                    DataRoutes::Catalog => None,
                };
                let request = DecodedHandoff::try_from(&body).map_err(before)?;
                let handed = verbs::handoff(bound, request, |predecessor| call.handoff(predecessor, successor));
                let answered = handed.await.map_err(|status| WriteStatus::of_handler(Verb::Handoff, status))?;
                Ok(answered.reply)
            },
            |mut client, request| async move { client.handoff(request).await },
        ).await
    }

    async fn erase_status(&self, request: Request<proto::EraseStatusRequest>) -> Result<Response<proto::EraseStatusReply>, Status> {
        let request = self.unary_request(request, UnaryBudget::Message(32))?;
        let body = &request.body;
        request.admitted.principal().require_erasure(&body.database).map_err(pre)?;
        let decoded = DecodedEraseStatus::try_from(body)?;
        let route = WriterRoute {
            verb: WriterVerb::EraseStatus { at_epoch: decoded.writer_epoch.is_some() },
            name: body.database.clone(), epoch: decoded.writer_epoch,
        };
        self.unary_writer_write(
            request, route,
            move |call, _, _, _| async move {
                let bound = call.database_id();
                verbs::erase_status(bound, decoded, |request| call.erase_status(request)).await
            },
            |mut client, request| async move { client.erase_status(request).await },
        ).await
    }

    /// A control account or an assigned custodian asks the serving writer.
    /// A relay repeats this check, and binding checks the exact database birth.
    async fn raise_floor(&self, request: Request<proto::RaiseFloorRequest>) -> Result<Response<proto::RaiseFloorReply>, WriteStatus> {
        let before = |status| WriteStatus::before(Verb::RaiseFloor, status);
        let request = self.unary_request(request, UnaryBudget::Message(32)).map_err(before)?;
        let body = &request.body;
        let principal = request.admitted.principal();
        if let Some(capability) = principal.capability() {
            let decoded = DecodedRaiseFloor::try_from(body).map_err(before)?;
            if !capability.admits_floor_request(decoded.database.0, self.0.wall.now()).map_err(|error| before(pre(error)))? {
                return Err(before(forbidden_status("History floor authority requires a grant for this database")));
            }
        } else {
            if principal.proved_account().is_none() {
                return Err(before(forbidden_status("History floor authority requires a proved account")));
            }
            principal.authorize_control(&body.database).map_err(|error| before(pre(error)))?;
        }
        let route = WriterRoute { verb: WriterVerb::RaiseFloor, name: body.database.clone(), epoch: body.writer_epoch };
        self.unary_write(
            request, route,
            move |call, body, _, _| async move {
                let bound = call.database_id();
                let request = DecodedRaiseFloor::try_from(&body).map_err(before)?;
                verbs::raise_floor(bound, request, |requested| call.raise_floor(requested)).await
                    .map_err(|status| WriteStatus::of_handler(Verb::RaiseFloor, status))
            },
            |mut client, request| async move { client.raise_floor(request).await },
        ).await
    }

    /// One submit session, whose definite answers travel only in a `SubmitReply`. A `Status` here or on its stream was
    /// raised without comparing the receipt of the caller's key, so it leaves that key unsettled and keeps its reason.
    /// One raised before a request reached a writer also states that this exchange appended nothing for the requests it
    /// has not answered. The session answers its requests in order, so no unanswered one precedes the refused one.
    async fn submit(&self, request: Request<Streaming<SubmitRequest>>) -> Result<Response<Replies<proto::SubmitReply>>, WriteStatus> {
        let replies = self.submit_session(request).await.map_err(WriteStatus::unappended)??;
        Ok(replies.map(|replies| replies.map_err(WriteStatus::into_status).boxed()))
    }

    /// The first request fixes the session's database and requested writer epoch.
    /// The serving writer compares retained receipts before admitting that epoch for fresh work.
    /// The outer error precedes every handoff of a request; the inner one is a relayed session's own.
    async fn submit_session(&self, request: Request<Streaming<SubmitRequest>>) -> Result<Result<Response<SubmitReplies>, WriteStatus>, Status> {
        if rtdb_effects::buggify!("adapter_server.data.yield_before_submit", 100_000) {
            rtdb_effects::yield_now().await;
        }
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let controls = self.admit_controls(&admitted, request.metadata(), false)?;
        let deadline = controls.deadline;
        let (metadata, _, mut requests) = request.into_parts();
        let Some(first) = run_until(&admitted, self.0.monotonic.as_ref(), deadline, requests.message(), RefusalEffect::NotApplied).await?
            .map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?
        else {
            return Ok(Ok(Response::new(futures::stream::empty().boxed())));
        };
        let asked = proto::submit_request::Bound::told(first.bound.as_ref()).map_err(rtdb_adapter_api::status::field_refused)?;
        let (name, writer_epoch) = (first.database.clone(), asked.copied());
        let first_wire_bytes = first.encoded_len();
        let first_charge = charge(admitted.memory(), first_wire_bytes, 32)?;
        let first_decoded = DecodedSubmit::decode(&first, first_wire_bytes, admitted.memory())?;
        let rights = first_decoded.required_rights();
        if rights.contains(Right::Erase) {
            admitted.principal().require_erasure(&name).map_err(pre)?;
        }
        let opens = WriterVerb::Submit { writes: rights.contains(Right::Write) };
        for right in rights.iter() {
            self.admit(&admitted, &name, right)?;
        }
        let (mut call, held) = match self.writer(&admitted, &name, writer_epoch, opens).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => return Ok(self.relay_submit(admitted, peer, metadata, first, requests, deadline).await),
        };
        let fence_actor = self.fence_actor(&admitted);
        let first_digest = rtdb_adapter_api::evidence::member_read::message_digest(&first);
        let binding = run(&admitted, call.bind_submit_writer(), relay_effect(Verb::Submit)).await?.map_err(pre)?;
        let database = Arc::clone(call.database());
        let mut next = Some(verbs::SubmitSession::new(binding));
        let service = self.clone();
        let replies: SubmitReplies = Box::pin(async_stream::try_stream! {
            let _held = held;
            // The submit read ahead to bind the session goes first.
            let mut pending = Some((first_decoded, first_charge, first_digest));
            while let Some(session) = next {
                let (request, _charged, digest) = match pending.take() {
                    Some(request) => request,
                    None => {
                        let Some(request) = run(&admitted, requests.message(), RefusalEffect::NotApplied).await
                            .map_err(WriteStatus::unappended)?.map_err(WriteStatus::unappended)?
                        else { break };
                        let bound = proto::submit_request::Bound::told(request.bound.as_ref()).map_err(rtdb_adapter_api::status::field_refused)
                            .map_err(WriteStatus::unappended)?;
                        if !service_step::submit_frame_matches_session(request.database == name, bound.copied() == writer_epoch) {
                            Err(WriteStatus::unappended(invalid_request_status("A submit session names one database and writer epoch")))?;
                        }
                        let wire_bytes = request.encoded_len();
                        let charged = charge(admitted.memory(), wire_bytes, 32).map_err(WriteStatus::unappended)?;
                        let digest = rtdb_adapter_api::evidence::member_read::message_digest(&request);
                        (DecodedSubmit::decode(&request, wire_bytes, admitted.memory()).map_err(WriteStatus::unappended)?, charged, digest)
                    }
                };
                call.descendant_reader = service.family_subjects().and_then(|family| family.descendant_reader(&admitted, &metadata, deadline, digest));
                let database_id = to_wire(request.database);
                let (decided, mut progress) = tokio::sync::oneshot::channel();
                let submitted = session.submit(request, |writer, order| call.submit(writer, order, decided, fence_actor));
                let submitted = run_until(&admitted, service.0.monotonic.as_ref(), deadline, submitted, relay_effect(Verb::Submit));
                tokio::pin!(submitted);
                let progress_reply = |decided: rtdb_typed::submit::Decided| proto::SubmitReply {
                    database_id: database_id.clone(), refusal_site: None, refusal_evidence: None,
                    outcome: Some(proto::submit_reply::Outcome::Decided(proto::Decided {
                        position: decided.position,
                        generation: Some(rtdb_adapter_api::typed::speculative_generation_to_wire(decided.generation)),
                    })),
                };
                let (progress, result) = tokio::select! {
                    biased;
                    decided = &mut progress => (decided.ok(), None),
                    result = &mut submitted => (progress.try_recv().ok(), Some(result)),
                };
                if let Some(decided) = progress {
                    service.check_handed(&admitted, &database).await?;
                    yield progress_reply(decided);
                }
                let submitted = match result {
                    Some(result) => result,
                    None => submitted.await,
                }.map_err(WriteStatus::unsettled)?.map_err(WriteStatus::unsettled)?;
                service.check_handed(&admitted, &database).await?;
                yield submitted.reply;
                next = submitted.next;
            }
        });
        Ok(Ok(Response::new(replies)))
    }

    /// Relays a submit session to the writer's node: the submit read ahead first, then the rest as they arrive.
    async fn relay_submit(
        &self, admitted: Admitted, peer: CellChannel, metadata: MetadataMap, first: SubmitRequest,
        mut requests: Streaming<SubmitRequest>, deadline: Option<Tick>,
    ) -> Result<Response<SubmitReplies>, WriteStatus> {
        let mut client = relay_to_peer(peer).await.map_err(WriteStatus::unappended)?;
        let (input_failure, mut failed_input) = tokio::sync::oneshot::channel();
        let forwarded = async_stream::stream! {
            yield first;
            while let Some(item) = requests.next().await {
                match item {
                    Ok(request) => yield request,
                    Err(error) => { let _ = input_failure.send(status_from_external(error, RefusalEffect::NotApplied)); break; }
                }
            }
        };
        let effect = relay_effect(Verb::Submit);
        let relayed_req = relayed_with_deadline(&metadata, forwarded, self.0.monotonic.as_ref(), deadline, RefusalEffect::NotApplied).map_err(WriteStatus::unappended)?;
        let replies = relayed_reply(run_until(&admitted, self.0.monotonic.as_ref(), deadline, client.submit(relayed_req), effect).await, effect).map_err(WriteStatus::unsettled)?;
        let mut peer_replies = replies.into_inner();
        let replies: SubmitReplies = Box::pin(async_stream::try_stream! {
            let _admitted = admitted;
            while let Some(reply) = peer_replies.next().await { yield reply.map_err(WriteStatus::unsettled)?; }
            if let Ok(error) = failed_input.try_recv() {
                Err(WriteStatus::unsettled(error))?;
            }
        });
        Ok(Response::new(replies))
    }

    async fn sealed_changes(&self, request: Request<proto::SealedChangesRequest>) -> Result<Response<proto::SealedChangesReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let controls = self.admit_controls(&admitted, request.metadata(), false)?;
        let deadline = controls.deadline;
        read_right(&admitted)?;
        let origin = admitted.origin();
        let body = request.into_inner();
        if let Some(authorized_pool) = origin.authorized_pool.as_ref() {
            require_owner_scope(true, body.owner_scope.is_some())?;
            let DataRoutes::Pool(routes) = &self.0.routes else {
                return Err(forbidden_status("An owner-scoped archive requires a data pool"));
            };
            let mut decoded = DecodedSealedChanges::try_from(body)?;
            let scope = decoded.owner_scope.take()
                .ok_or_else(|| invalid_request_status("The routed request names no owner scope"))?;
            let (range, report) = (decoded.range, decoded.work.clone());
            let response = run_until(&admitted, self.0.monotonic.as_ref(), deadline, OwnerFeedPort::sealed(Arc::clone(&routes.heads), decoded, scope,
                authorized_pool.as_str(), Arc::clone(admitted.principal()), origin.clone()), RefusalEffect::NotApplied).await?;
            let answer = verbs::sealed_changes_reply(range, &report, response)?;
            return Ok(Response::new(released_reply(answer, Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall))?));
        }
        let backend = self.heads(&admitted, body.writer_epoch)?;
        let answer = run_until(&admitted, self.0.monotonic.as_ref(), deadline, verbs::sealed_changes(&backend, body), RefusalEffect::NotApplied).await??;
        Ok(Response::new(released_reply(answer, Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall))?))
    }

    async fn sealed_read(&self, request: Request<proto::SealedReadRequest>) -> Result<Response<proto::SealedReadReply>, Status> {
        let report = ReadReport::from(request.get_ref().report_work);
        self.sealed_read_with_report(request, &report).await.map_err(|error| read_status(error, &report))
    }

    async fn sealed_read_with_report(
        &self, request: Request<proto::SealedReadRequest>, report: &ReadReport,
    ) -> Result<Response<proto::SealedReadReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let controls = self.admit_controls(&admitted, request.metadata(), true)?;
        read_right(&admitted)?;
        let body = request.into_inner();
        let resume_bytes = body.resume_bytes();
        let _cursor_charge = service_step::sealed_read_charges_cursor(resume_bytes)
            .then(|| charge(admitted.memory(), resume_bytes, 4)).transpose()?;
        let backend = self.heads(&admitted, None)?;
        let answer = run_until(&admitted, self.0.monotonic.as_ref(), controls.deadline, verbs::sealed_read(&backend, body, report), RefusalEffect::NotApplied).await??;
        Ok(Response::new(released_reply(answer, Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall))?))
    }

    // The shared heads route admits ReadFootprint against each exact target before opening its operational projection.
    async fn retained_footprint(&self, request: Request<proto::RetainedFootprintRequest>) -> Result<Response<proto::RetainedFootprintReply>, Status> {
        let request = self.unary_request(request, UnaryBudget::Uncharged)?;
        self.released_directory(Verb::RetainedFootprint, request, |heads, body| async move {
            verbs::retained_footprint(&heads, body).await
        }).await
    }

    async fn retained_floor(&self, request: Request<proto::RetainedFloorRequest>) -> Result<Response<proto::RetainedFloorReply>, Status> {
        let request = self.unary_request(request, UnaryBudget::Uncharged)?;
        self.released_directory(Verb::RetainedFloor, request, |heads, body| async move {
            verbs::retained_floor(&heads, body).await
        }).await
    }

    async fn family_relay_capabilities(&self, request: Request<proto::Empty>) -> Result<Response<proto::Capabilities>, Status> {
        rtdb_grpc::admission::PublicCall::of(&request)?;
        self.require_features(request.metadata())?;
        let family_subjects = self.family_member_routing().is_some();
        Ok(Response::new(advertised_capabilities(false, family_subjects, false)))
    }

    async fn capabilities(&self, request: Request<proto::Empty>) -> Result<Response<proto::Capabilities>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let _controls = self.admit_controls(&admitted, request.metadata(), false)?;
        Ok(Response::new(advertised_capabilities(self.supports_owner_feeds(), self.family_member_routing().is_some(), self.supports_owner_counters())))
    }
}

/// Whether `key` is the address of a unit binding under a label that the caller may write. Its place mints the binding.
fn binds_unit(table: &rtdb_typed::model::TableName, key: &[u8], visibility: &DecisionScope) -> bool {
    let Some((place, subject)) = rtdb_value::place::split_key(key) else { return false };
    *table == rtdb_typed::erase::binding::table()
        && (1..=rtdb_typed::model::MAX_KEY_BYTES).contains(&place.len())
        && subject.len() == 32
        && visibility.admits_write_label(place)
}

fn place_reply(cell: Cell) -> proto::PlaceReply {
    let unit_prefix = verbs::advertises_home_unit_prefix().then(|| Cell::unit_prefix(cell));
    let cell = match cell {
        Cell::Home => None,
        Cell::At(cell) => Some(cell),
    };
    proto::PlaceReply { cell, unit_prefix }
}

/// The answer to a path this service does not serve.
fn unimplemented() -> http::Response<Body> {
    crate::protocol::status::unsupported_status("rtdb.data.v1.Data", "Unknown rtdb.data.v1.Data method").into_http()
}

/// Decode and encode a Read forwarded by a cell ingress using the ordinary Read budgets.
pub async fn serve_forwarded_read<F, Fut, S>(request: http::Request<Body>, forward: F) -> http::Response<Body>
where
    F: FnOnce(Request<proto::ReadRequest>) -> Fut,
    Fut: Future<Output = Result<Response<S>, Status>>,
    S: Stream<Item = Result<proto::ReadReply, Status>> + Send + 'static,
{
    crate::dispatch::grpc(ReadCodec::default(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES))
        .server_streaming(crate::dispatch::Handler::new(forward), request).await
}

/// Decode a routed member exchange at cell ingress before sending it to the target pool.
pub async fn serve_forwarded_member<M, R, F, Fut>(request: http::Request<Body>, forward: F) -> http::Response<Body>
where
    M: prost::Name + Default + Send + 'static,
    R: Message + Send + 'static,
    F: FnOnce(Request<M>) -> Fut,
    Fut: Future<Output = Result<Response<R>, Status>>,
{
    crate::dispatch::grpc(CheckedRequestCodec::default(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES))
        .unary(crate::dispatch::Handler::new(forward), request).await
}

fn decode_place_census_args(
    body: &proto::PlaceCensusRequest,
) -> Result<(rtdb_typed::model::TableName, rtdb_typed::place_census::Start, std::num::NonZeroUsize), Status> {
    use proto::place_census_request;
    use rtdb_typed::place_census::Start;
    let limit = std::num::NonZeroUsize::new(body.limit as usize)
        .filter(|limit| page_fits(limit.get(), rtdb_index::occupancy::MAX_PAGE_PLACES))
        .ok_or_else(|| invalid_request_status("Place census limit must be from 1 to 256"))?;
    let table = rtdb_adapter_api::typed::table(body.table.as_ref())?;
    let start = match &body.start {
        None => Start::Head,
        Some(place_census_request::Start::At(at)) => Start::At(*at),
        Some(place_census_request::Start::Continuation(token)) => Start::Resume(token.to_vec()),
    };
    Ok((table, start, limit))
}

fn encode_place_census_next(
    next: rtdb_typed::place_census::Next,
) -> (Option<proto::place_census_reply::Next>, Option<bytes::Bytes>) {
    use proto::place_census_reply;
    use rtdb_typed::place_census::Next;
    match next {
        Next::Continuation(token) => (Some(place_census_reply::Next::Continuation(token.into())), None),
        Next::Witness(seal) => (Some(place_census_reply::Next::Witness(seal.into())), None),
        Next::HeldRange { continuation, witness } => {
            (continuation.map(|token| place_census_reply::Next::Continuation(token.into())), Some(witness.into()))
        }
    }
}

fn placed_to_read_placed(placed: Placed<ReadCall>) -> ReadPlaced {
    match placed {
        Placed::Here(call, held) => ReadPlaced::Here(call, held),
        Placed::Peer(peer) => ReadPlaced::Peer(peer, None),
    }
}

fn require_unrestricted_plan_visibility(principal: &rtdb_auth::Principal, database: &str) -> Result<(), Status> {
    if !service_step::read_visibility_unrestricted(principal.reader_scope(database) == ScopeFilter::Unrestricted) {
        return Err(unsupported_status(rtdb_principal::ROW_VISIBILITY, "Typed join planning requires unrestricted row visibility"));
    }
    Ok(())
}

fn decode_plan_join_order_request(
    admitted: &Admitted, body: &proto::PlanJoinOrderRequest,
) -> Result<(DecodedPlanJoinOrder, Arc<MemoryReservation>), Status> {
    let wire_bytes = body.encoded_len();
    body.check_bytes(wire_bytes)?;
    let charged = charge(admitted.memory(), wire_bytes, 32)?;
    Ok((DecodedPlanJoinOrder::try_from(body)?, charged))
}

fn build_plan_join_order_refusal(reason: Reason, report: &ReadReport) -> proto::Refusal {
    let mut refusal = proto::Refusal::for_verb(Verb::PlanJoinOrder, reason, true);
    if let Err(error) = crate::protocol::status::attach_read_evidence(&mut refusal, report.evidence()) {
        refusal = proto::Refusal::for_verb(Verb::PlanJoinOrder, crate::protocol::status::reason_for_anomaly(&error), true);
    }
    refusal
}

fn build_plan_join_order_response(
    bound: DatabaseId, decoded: &DecodedPlanJoinOrder, planned: &super::adapter::PlannedJoinOrder,
) -> Result<Response<proto::PlanJoinOrderReply>, Status> {
    let position = planned.cut.basis.position();
    let cut = proto::Cut {
        database_id: to_wire(bound),
        position: Some(position),
        time_micros: service_step::planned_cut_has_time(position).then_some(planned.cut.system_time.0),
    };
    let edep_evidence = edep::encode(planned.custody_edep, edep::Opening::SingleLog, position).map_err(pre)?;
    let answer = plan_join_order_answer_to_wire(
        &decoded.plan_request, cut, &planned.choice, Some(planned.served_by_replica), edep_evidence,
    ).map_err(|error| internal_status(error.to_string(), RefusalEffect::NotApplied))?;
    Ok(Response::new(proto::PlanJoinOrderReply {
        database_id: to_wire(bound),
        outcome: Some(proto::plan_join_order_reply::Outcome::Plan(answer)),
    }))
}

fn prepare_relayed_plan_request(
    metadata: &MetadataMap, body: proto::PlanJoinOrderRequest, monotonic: &dyn Monotonic, deadline: Option<Tick>, index: Option<CertifiedCut>,
) -> Result<Request<proto::PlanJoinOrderRequest>, Status> {
    let mut request = relayed_with_deadline(metadata, body, monotonic, deadline, RefusalEffect::NotApplied)?;
    if let Some(CertifiedCut { basis, .. }) = index {
        request.metadata_mut().insert_bin(
            READ_INDEX_HEADER,
            tonic::metadata::MetadataValue::from_bytes(&basis.to_bytes()),
        );
    }
    request.metadata_mut().insert(GATEWAY_RELAY_WITNESS_HEADER, tonic::metadata::MetadataValue::from_static("forward"));
    Ok(request)
}

fn plan_answer_position(answer: &proto::PlanJoinOrderAnswer) -> Result<u64, Status> {
    match &answer.cut {
        Some(cut) => match cut.told() {
            Ok(told) => Ok(told.position),
            Err(_error) => Err(internal_status("The peer planned without a cut", RefusalEffect::NotApplied)),
        },
        None => Err(internal_status("The peer planned without a cut", RefusalEffect::NotApplied)),
    }
}

fn observe_refusal_edep_and_owners(report: &ReadReport, refusal: &proto::Refusal) -> Result<(), Status> {
    observe_wire_edep(report, refusal.admitted_edep())?;
    for owner in &refusal.registry_owners {
        let version = owner.admitted_edep().map_err(pre)?.map(|(_, version)| version);
        report.observe_registry_cover(owner.told_owner().map_err(pre)?, version).map_err(pre)?;
    }
    Ok(())
}

async fn bind_changes_pin(
    admitted: &Admitted, port: &mut FeedPort, bound: DatabaseId, open: &DecodedChangesOpen,
) -> Result<(), Status> {
    if let Some(id) = open.pin_id {
        crate::protocol::database::admit(bound, &open.database.0)
            .map_err(|reason| owner_feed_refusal(reason, "Changes pin refused"))?;
        run(admitted, port.bind_history_pin(id, open.starting.position), RefusalEffect::NotApplied).await?
            .map_err(|reason| owner_feed_refusal(reason, "Changes pin refused"))?;
    }
    Ok(())
}

fn route_group_code(path: &str) -> u8 {
    match path {
        data_paths::READ | data_paths::PLAN_JOIN_ORDER | data_paths::SUBMIT | data_paths::CHANGES | data_paths::SEALED_CHANGES
        | data_paths::ADMIT_PUBLICATION_PART | data_paths::PUBLISH | data_paths::PUBLISH_PAGES | data_paths::ABANDON | data_paths::READ_INDEX
        | data_paths::FAMILY_RELAY_CAPABILITIES | data_paths::FAMILY_SCAN | data_paths::FAMILY_MEMBER_PAGE
        | data_paths::DESCENDANT_BINDING_PROBE | data_paths::PLACE | data_paths::PLACE_CENSUS | data_paths::SEALED_READ => 1,
        data_paths::READ_FENCES | data_paths::WATCH_INDEX_COVERAGE | data_paths::LIST_FENCE_ENROLLMENTS
        | data_paths::SWAP_FENCE_LINEAGE | data_paths::READ_FENCE_ACTOR | data_paths::SUBSCRIBE_GLOBAL_CHANGES
        | data_paths::OWNER_COUNTER_PAGE | data_paths::READ_GLOBAL_GENERATIONS | data_paths::OBSERVE_TRANSITIONS
        | data_paths::LOOKUP_REACTION_LAYOUT | data_paths::LOOKUP_REACTION_LANE => 2,
        data_paths::PENDING_ROW_DUES | data_paths::REACTION_DEBT | data_paths::PIN_FEED | data_paths::RELEASE_FEED_PIN
        | data_paths::READ_PIN_REGISTER | data_paths::HANDOFF | data_paths::ERASE_STATUS | data_paths::READ_RECOVERY_CERTIFICATE
        | data_paths::RAISE_FLOOR | data_paths::RETAINED_FOOTPRINT | data_paths::RESTORABLE_FLOORS
        | data_paths::RETAINED_FLOOR | data_paths::LOGICAL_CENSUS | data_paths::CAPABILITIES => 3,
        _ => 0,
    }
}

fn data_ops_subgroup(path: &str) -> u8 {
    match path {
        data_paths::READ | data_paths::PLAN_JOIN_ORDER | data_paths::SUBMIT | data_paths::CHANGES | data_paths::SEALED_CHANGES => 1,
        data_paths::ADMIT_PUBLICATION_PART | data_paths::PUBLISH | data_paths::PUBLISH_PAGES | data_paths::ABANDON | data_paths::READ_INDEX => 2,
        _ => 3,
    }
}

fn control_ops_subgroup(path: &str) -> u8 {
    match path {
        data_paths::READ_FENCES | data_paths::WATCH_INDEX_COVERAGE | data_paths::LIST_FENCE_ENROLLMENTS
        | data_paths::SWAP_FENCE_LINEAGE | data_paths::READ_FENCE_ACTOR => 1,
        _ => 2,
    }
}

fn lifecycle_ops_subgroup(path: &str) -> u8 {
    match path {
        data_paths::PENDING_ROW_DUES | data_paths::REACTION_DEBT | data_paths::PIN_FEED
        | data_paths::RELEASE_FEED_PIN | data_paths::READ_PIN_REGISTER => 1,
        data_paths::HANDOFF | data_paths::ERASE_STATUS | data_paths::READ_RECOVERY_CERTIFICATE | data_paths::RAISE_FLOOR => 2,
        _ => 3,
    }
}

crate::dispatch::http_service!(DataService);

impl DataService {
    fn dispatch(&self, request: http::Request<Body>) -> crate::dispatch::HttpReply {
        if let Err(status) = rtdb_grpc::router::require_egress(request.extensions()) {
            let refused = Self::refusal(request.uri().path(), status);
            return Box::pin(async move { Ok(refused.into_http()) });
        }
        match service_step::dispatch_group_of(route_group_code(request.uri().path())) {
            service_step::DispatchGroup::DataOps => self.dispatch_data_ops(request),
            service_step::DispatchGroup::ControlOps => self.dispatch_control_ops(request),
            service_step::DispatchGroup::LifecycleOps => self.dispatch_lifecycle_ops(request),
            service_step::DispatchGroup::Unknown => Box::pin(async move { Ok(unimplemented()) }),
        }
    }

    fn dispatch_data_ops(&self, request: http::Request<Body>) -> crate::dispatch::HttpReply {
        match data_ops_subgroup(request.uri().path()) {
            1 => self.dispatch_read_write(request),
            2 => self.dispatch_publication(request),
            _ => self.dispatch_family_place(request),
        }
    }

    fn dispatch_control_ops(&self, request: http::Request<Body>) -> crate::dispatch::HttpReply {
        match control_ops_subgroup(request.uri().path()) {
            1 => self.dispatch_fences(request),
            _ => self.dispatch_reactions(request),
        }
    }

    fn dispatch_lifecycle_ops(&self, request: http::Request<Body>) -> crate::dispatch::HttpReply {
        match lifecycle_ops_subgroup(request.uri().path()) {
            1 => self.dispatch_pins(request),
            2 => self.dispatch_lifecycle(request),
            _ => self.dispatch_directory(request),
        }
    }

    fn dispatch_read_write(&self, request: http::Request<Body>) -> crate::dispatch::HttpReply {
        let service = self.clone();
        match request.uri().path() {
            data_paths::READ => streaming_route!(
                server_streaming, request, move |request: Request<proto::ReadRequest>| async move { service.read(request).await },
                ReadCodec::default(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES)
            ),
            data_paths::PLAN_JOIN_ORDER => {
                unary_route!(service, request, plan_join_order, proto::PlanJoinOrderRequest, proto::PlanJoinOrderReply, ReadCodec::default())
            }
            data_paths::SUBMIT => streaming_route!(
                streaming, request, move |request: Request<Streaming<SubmitRequest>>| async move { service.submit(request).await.map_err(WriteStatus::into_status) },
                CheckedRequestCodec::default(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES)
            ),
            data_paths::CHANGES => streaming_route!(
                streaming, request, move |request: Request<Streaming<proto::ChangesCommand>>| async move { service.changes(request).await },
                CheckedRequestCodec::default(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES)
            ),
            data_paths::SEALED_CHANGES => {
                unary_route!(service, request, sealed_changes, proto::SealedChangesRequest, proto::SealedChangesReply, ReadCodec::default())
            }
            _ => Box::pin(async move { Ok(unimplemented()) }),
        }
    }

    fn dispatch_publication(&self, request: http::Request<Body>) -> crate::dispatch::HttpReply {
        let service = self.clone();
        match request.uri().path() {
            data_paths::ADMIT_PUBLICATION_PART => {
                unary_route!(service, request, admit_publication_part, proto::AdmitPublicationPartRequest,
                    proto::AdmitPublicationPartReply, CheckedRequestCodec::default())
            }
            data_paths::PUBLISH => {
                unary_route!(service, request, publish, proto::PublishRequest, proto::SubmitReply, KeyedRequestCodec::default())
            }
            data_paths::PUBLISH_PAGES => streaming_route!(
                server_streaming, request, move |request: Request<proto::PublishRequest>| async move { service.publish_pages(request).await.map_err(WriteStatus::into_status) },
                KeyedRequestCodec::default(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES)
            ),
            data_paths::ABANDON => unary_route!(service, request, abandon, proto::AbandonRequest, proto::AbandonReply),
            data_paths::READ_INDEX => unary_route!(service, request, read_index, proto::ReadIndexRequest, proto::ReadIndexReply),
            _ => Box::pin(async move { Ok(unimplemented()) }),
        }
    }

    fn dispatch_family_place(&self, request: http::Request<Body>) -> crate::dispatch::HttpReply {
        let service = self.clone();
        match request.uri().path() {
            data_paths::FAMILY_RELAY_CAPABILITIES => unary_route!(service, request, family_relay_capabilities, proto::Empty, proto::Capabilities,
                CheckedRequestCodec::default(), Some(crate::cell::service::MAX_PUBLIC_REQUEST_BYTES), Some(MAX_MESSAGE_BYTES)),
            data_paths::FAMILY_SCAN => streaming_route!(
                streaming, request, move |request: Request<Streaming<proto::FamilyScanCommand>>| async move { service.family_scan(request).await },
                CheckedRequestCodec::default(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES)
            ),
            data_paths::FAMILY_MEMBER_PAGE => unary_route!(service, request, family_member_page, proto::FamilyMemberPageRequest, proto::FamilyMemberPageReply),
            data_paths::DESCENDANT_BINDING_PROBE => unary_route!(service, request, descendant_binding_probe, proto::DescendantBindingProbeRequest, proto::DescendantBindingProbeReply),
            data_paths::PLACE => unary_route!(service, request, place, proto::PlaceRequest, proto::PlaceReply),
            data_paths::PLACE_CENSUS => unary_route!(service, request, place_census, proto::PlaceCensusRequest, proto::PlaceCensusReply),
            data_paths::SEALED_READ => {
                unary_route!(service, request, sealed_read, proto::SealedReadRequest, proto::SealedReadReply, ReadCodec::default())
            }
            _ => Box::pin(async move { Ok(unimplemented()) }),
        }
    }

    fn dispatch_fences(&self, request: http::Request<Body>) -> crate::dispatch::HttpReply {
        let service = self.clone();
        match request.uri().path() {
            data_paths::READ_FENCES => unary_route!(service, request, read_fences, proto::ReadFencesRequest, proto::FencePage),
            data_paths::WATCH_INDEX_COVERAGE => unary_route!(service, request, watch_index_coverage, proto::WatchIndexCoverageRequest, proto::WatchIndexCoverageReply),
            data_paths::LIST_FENCE_ENROLLMENTS => unary_route!(service, request, list_fence_enrollments, proto::ListFenceEnrollmentsRequest, proto::ListFenceEnrollmentsReply),
            data_paths::SWAP_FENCE_LINEAGE => unary_route!(service, request, swap_fence_lineage, proto::SwapFenceLineageRequest, proto::SwapFenceLineageReply, CheckedRequestCodec::default()),
            data_paths::READ_FENCE_ACTOR => unary_route!(service, request, read_fence_actor, proto::ReadFenceActorRequest, proto::ReadFenceActorReply),
            _ => Box::pin(async move { Ok(unimplemented()) }),
        }
    }

    fn dispatch_reactions(&self, request: http::Request<Body>) -> crate::dispatch::HttpReply {
        let service = self.clone();
        match request.uri().path() {
            data_paths::SUBSCRIBE_GLOBAL_CHANGES => streaming_route!(
                server_streaming, request, move |request: Request<proto::SubscribeGlobalChangesRequest>| async move { service.subscribe_global_changes(request).await },
                CheckedRequestCodec::default(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES)
            ),
            data_paths::OWNER_COUNTER_PAGE => unary_route!(service, request, owner_counter_page, proto::OwnerCounterPageRequest, proto::OwnerCounterPage),
            data_paths::OBSERVE_TRANSITIONS => unary_route!(service, request, observe_transitions, proto::ObserveTransitionsRequest, proto::ObserveTransitionsReply),
            data_paths::READ_GLOBAL_GENERATIONS => unary_route!(service, request, read_global_generations, proto::ReadGlobalGenerationsRequest, proto::ReadGlobalGenerationsReply),
            data_paths::LOOKUP_REACTION_LAYOUT => unary_route!(service, request, lookup_reaction_layout, proto::LookupReactionLayoutRequest, proto::LookupReactionLayoutReply),
            data_paths::LOOKUP_REACTION_LANE => unary_route!(service, request, lookup_reaction_lane, proto::LookupReactionLaneRequest, proto::LookupReactionLaneReply),
            _ => Box::pin(async move { Ok(unimplemented()) }),
        }
    }

    fn dispatch_pins(&self, request: http::Request<Body>) -> crate::dispatch::HttpReply {
        let service = self.clone();
        match request.uri().path() {
            data_paths::PENDING_ROW_DUES => {
                unary_route!(service, request, pending_row_dues, proto::PendingRowDuesRequest, proto::PendingRowDuesReply)
            }
            data_paths::REACTION_DEBT => unary_route!(service, request, reaction_debt, proto::ReactionDebtRequest, proto::ReactionDebtReply),
            data_paths::PIN_FEED => unary_route!(service, request, pin_feed, proto::PinFeedRequest, proto::PinFeedReply),
            data_paths::RELEASE_FEED_PIN => unary_route!(service, request, release_feed_pin, proto::ReleaseFeedPinRequest, proto::ReleaseFeedPinReply),
            data_paths::READ_PIN_REGISTER => unary_route!(service, request, read_pin_register, proto::ReadPinRegisterRequest, proto::ReadPinRegisterReply),
            _ => Box::pin(async move { Ok(unimplemented()) }),
        }
    }

    fn dispatch_lifecycle(&self, request: http::Request<Body>) -> crate::dispatch::HttpReply {
        let service = self.clone();
        match request.uri().path() {
            data_paths::HANDOFF => unary_route!(service, request, handoff, proto::HandoffRequest, proto::HandoffReply),
            data_paths::ERASE_STATUS => {
                unary_route!(service, request, erase_status, proto::EraseStatusRequest, proto::EraseStatusReply)
            }
            data_paths::READ_RECOVERY_CERTIFICATE => {
                unary_route!(service, request, read_recovery_certificate, proto::ReadRecoveryCertificateRequest, proto::ReadRecoveryCertificateReply)
            }
            data_paths::RAISE_FLOOR => {
                unary_route!(service, request, raise_floor, proto::RaiseFloorRequest, proto::RaiseFloorReply)
            }
            _ => Box::pin(async move { Ok(unimplemented()) }),
        }
    }

    fn dispatch_directory(&self, request: http::Request<Body>) -> crate::dispatch::HttpReply {
        let service = self.clone();
        match request.uri().path() {
            data_paths::RETAINED_FOOTPRINT => {
                unary_route!(service, request, retained_footprint, proto::RetainedFootprintRequest, proto::RetainedFootprintReply)
            }
            data_paths::RESTORABLE_FLOORS => {
                unary_route!(service, request, restorable_floors, proto::RestorableFloorsRequest, proto::RestorableFloorsReply)
            }
            data_paths::RETAINED_FLOOR => {
                unary_route!(service, request, retained_floor, proto::RetainedFloorRequest, proto::RetainedFloorReply)
            }
            data_paths::LOGICAL_CENSUS => {
                unary_route!(service, request, logical_census, proto::LogicalCensusRequest, proto::LogicalCensusReply)
            }
            data_paths::CAPABILITIES => unary_route!(service, request, capabilities, proto::Empty, proto::Capabilities),
            _ => Box::pin(async move { Ok(unimplemented()) }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{requirement::{Callee, require}, status::unmet_requirement_status};
    use rtdb_adapter_api::requirement::{Requirement, SERVED_REVISION_FEATURE, ServedRevisions};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_grpc::deadline::GRPC_TIMEOUT_HEADER;

    #[test]
    fn a_follower_keeps_the_obtained_fanout_and_requires_the_entire_database_identity() {
        let certified = 1u128 << 127;
        assert_eq!(index_step::named_database(Some(0), certified), Named::Another);
        assert_eq!(index_step::named_database(None, certified), Named::Nothing);
        assert_eq!(index_step::named_database(Some(certified), certified), Named::Certified);
        assert_eq!(index_step::follower_index(Some(7), 7, (7, 3)), Some((7, 3)));
        assert_eq!(index_step::follower_index(Some(8), 7, (7, 3)), None);
        assert_eq!(index_step::follower_index(None, 0, (0, 4)), Some((0, 4)));
    }

    #[test]
    fn a_relay_refuses_a_page_below_its_certificate_or_of_another_database() {
        let page = |position| PageCut { position, speculative: None, proven: false };
        let cut = |database: u8, position| proto::Cut { database_id: to_wire(DatabaseId([database; 16])), position: Some(position), time_micros: None };
        let certified = Cut::new([4; 16], 7);
        for (asked, database, position, passes) in [
            (ReadCut::Head, 4, 7, true), (ReadCut::Head, 4, 8, true), (ReadCut::Head, 4, 6, false), (ReadCut::Head, 5, 7, false),
            (ReadCut::Exact(5), 4, 5, true), (ReadCut::Exact(5), 4, 7, false),
        ] {
            let checked = check_relayed_page(asked, Some(&certified), Some(&cut(database, position)), page(position));
            assert_eq!(checked.is_ok(), passes, "{asked:?} {database} {position}");
        }
        assert!(check_relayed_page(ReadCut::Head, None, Some(&cut(4, 1)), page(1)).is_ok());
        assert!(check_relayed_page(ReadCut::Head, None, Some(&cut(4, 1)), PageCut { speculative: Some(1), ..page(1) }).is_err());
    }

    #[test]
    fn a_feed_relay_cannot_reuse_the_last_frame_witness() {
        use service_step::{FrameSource, MissingRelease, frame_delivery};
        assert_eq!(frame_delivery(FrameSource::Origin(7), Some(5)), Ok(Some(7)));
        assert_eq!(frame_delivery(FrameSource::Forward, Some(7)), Ok(Some(7)));
        assert_eq!(frame_delivery(FrameSource::Forward, None::<u8>), Err(MissingRelease));
        assert_eq!(frame_delivery(FrameSource::Unrouted, Some(7)), Ok(None));
    }

    #[tokio::test]
    async fn floor_advances_cannot_enter_the_feed_as_control_frames() {
        use proto::changes_reply::Outcome;

        let effects = rtdb_effects::system::effects();
        for outcome in [
            Outcome::FloorsAdvanced(proto::RestorableFloorsAdvanced {
                at: 7, floors: Some(proto::RestorableFloors::default()), interests: vec![1],
            }),
            Outcome::RetainedFloorAdvanced(proto::RetainedFloorAdvanced {
                at: 7, retained: Some(proto::RetainedFloor::default()), interests: vec![1],
            }),
        ] {
            let frame = FeedFrame::Control(proto::ChangesReply {
                database_id: to_wire(DatabaseId([4; 16])), outcome: Some(outcome), relay_witness: None,
            });
            let feed = futures::stream::iter([Ok(frame)]).boxed();
            let mut replies = released_feed(feed, Arc::clone(effects.monotonic()), Arc::clone(effects.wall()), FeedWitness::Unrouted);
            let error = replies.next().await.unwrap().unwrap_err();
            assert_eq!(error.code(), tonic::Code::Internal);
            let refusal = crate::protocol::status::decode_status_refusal(&error).unwrap();
            assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
            assert!(replies.next().await.is_none());
        }
    }

    async fn relay_session() -> RelaySession {
        use std::time::Duration;
        use rtdb_domain::names::NodeId;
        use rtdb_identity::{NodeIdentity, NodeSubject, PeerPolicy, PoolAddress, UrnSubjectCodec, Usage,
            local::LocalAuthority, network_caps::CellAdmission};
        use rtdb_net::{Acceptance, NetAddress, NetStream};

        let wall = rtdb_effects::system::wall();
        let authority = LocalAuthority::new(Arc::clone(&wall), Duration::from_secs(120), UrnSubjectCodec::logkeeper()).unwrap();
        let now = wall.now().to_system_time().unwrap();
        let pool = PoolAddress::new("cell", "pool").unwrap();
        let node = |n| authority.caller(NodeSubject::member(NodeId::new(uuid::Uuid::from_u128(n)).unwrap(), pool.clone()));
        let local = NodeIdentity::obtain(&node(1), authority.trust(), now).await.unwrap();
        let remote = NodeIdentity::obtain(&node(2), authority.trust(), now).await.unwrap();
        let client = local.client_config(PeerPolicy::Cell(pool.cell.clone())).unwrap();
        let server = Acceptance::Tls(remote.server_config(PeerPolicy::Cell(pool.cell.clone())).unwrap());
        let endpoint = |io| NetStream::plain(io, NetAddress::memory("peer"), rtdb_effects::system::monotonic());
        let (near, far) = tokio::io::duplex(16 << 10);
        let within = Duration::from_secs(5);
        let (near, _far) = tokio::try_join!(
            endpoint(near).secure_client("rtdb-peer".try_into().unwrap(), client, within),
            endpoint(far).secure_server(&server, within),
        ).unwrap();
        let channel = CellAdmission::new(local, wall).admit(near, Usage::Server).unwrap();
        assert!(channel.relay_member("elsewhere").is_err());
        channel.relay_member("pool").unwrap()
    }

    /// Scenario 2 (Phase 20, Lean `Logkeeper.WitnessedTime.Relay`): a relay releases an answer only while the origin's
    /// keeper witness, carried forward from the relay's anchor, says "not yet". History 3 (Phase 21, Lean
    /// `Logkeeper.Catalog.Credential.relay_use_precedes_end`): the peer certificate is a credential judged on that same
    /// carried witness, so an origin witness at or past `not_after` refuses the answer and one just before it shortens
    /// the window, whatever this host's wall clock reads. The window is monotonic-only.
    #[tokio::test]
    async fn relay_requires_a_live_carried_witness_and_a_live_peer_credential() {
        use std::time::Duration;
        use bijection_effects::SuspendSample;

        let peer = relay_session().await;
        let monotonic = rtdb_effects::system::monotonic();
        let anchor = RelayAnchor::sample(&monotonic);
        let witness = |deadline_us| RelayWitness { floor_us: 0, ceiling_us: 0, deadline_us };
        let mint = |deadline_us| AnswerRelease::relayed(peer.answer(), &witness(deadline_us), &anchor, &monotonic);
        assert!(mint(0).is_none(), "a deadline at the floor is past");
        let late = RelayWitness { floor_us: 40_000_000, ceiling_us: 41_000_000, deadline_us: 35_000_000 };
        assert!(AnswerRelease::relayed(peer.answer(), &late, &anchor, &monotonic).is_none());
        let short = mint(5_000_000).unwrap().windows()[0].allowance;
        assert!(short <= Duration::from_millis(3_334) && short > Duration::from_secs(3));
        let open = mint(i64::MAX).unwrap();
        assert_eq!(open.windows()[0].allowance, Duration::from_secs(30));
        let other = rtdb_effects::system::monotonic();
        assert!(DeliveryCutoff::relayed_window(other).unwrap().bounded_by(&open).is_none());
        assert!(DeliveryCutoff::relayed_window(Arc::clone(&monotonic)).unwrap().bounded_by(&open).is_some());
        assert!(matches!(open.windows()[0].clock, SuspendSample::ThroughSuspend(_)), "no wall clock bounds a relayed release");
        let unbounded = RelayWitness { floor_us: 0, ceiling_us: i64::MAX, deadline_us: i64::MAX };
        assert!(AnswerRelease::relayed(peer.answer(), &unbounded, &anchor, &monotonic).is_none());

        let not_after = peer.answer().credential_fence_us();
        let expired = RelayWitness { floor_us: not_after - 1, ceiling_us: not_after, deadline_us: i64::MAX };
        assert!(AnswerRelease::relayed(peer.answer(), &expired, &anchor, &monotonic).is_none(),
            "a certificate whose end the carried witness does not place in the future releases nothing");
        let ending = RelayWitness { floor_us: not_after - 3_000_000, ceiling_us: not_after - 3_000_000, deadline_us: i64::MAX };
        let window = AnswerRelease::relayed(peer.answer(), &ending, &anchor, &monotonic).unwrap().windows()[0].allowance;
        assert!(window < Duration::from_secs(2) && window > Duration::from_secs(1), "the credential shortens the window: {window:?}");
    }

    #[tokio::test]
    async fn relayed_frames_require_the_origin_witness_and_forward_it_unchanged() {
        let session = relay_session().await;
        let open = RelayWitness { floor_us: 0, ceiling_us: 0, deadline_us: i64::MAX };
        let past = RelayWitness { floor_us: 10, ceiling_us: 10, deadline_us: 5 };
        let frame = |witness: Option<RelayWitness>| Ok::<_, Status>(proto::ChangesReply {
            relay_witness: witness.as_ref().map(to_wire_witness),
            outcome: Some(proto::changes_reply::Outcome::Page(Default::default())),
            ..Default::default()
        });
        let monotonic = rtdb_effects::system::monotonic();
        let feed = |frames, routed| relayed_feed(futures::stream::iter(frames).boxed(), session.clone(),
            RelayAnchor::sample(&monotonic), Arc::clone(&monotonic), rtdb_effects::system::wall(), routed);
        for bad in [None, Some(past)] {
            let mut replies = feed(vec![frame(Some(open)), frame(bad), frame(Some(open))], false);
            assert_eq!(replies.next().await.unwrap().unwrap().relay_witness, None);
            assert!(replies.next().await.unwrap().is_err());
            assert!(replies.next().await.is_none());
        }
        let mut routed = feed(vec![frame(Some(open))], true);
        assert_eq!(routed.next().await.unwrap().unwrap().relay_witness, Some(to_wire_witness(&open)));
    }

    #[tokio::test]
    async fn a_relayed_page_of_globals_requires_the_origin_witness() {
        let session = relay_session().await;
        let open = RelayWitness { floor_us: 0, ceiling_us: 0, deadline_us: i64::MAX };
        let past = RelayWitness { floor_us: 10, ceiling_us: 10, deadline_us: 5 };
        let page = |witness: Option<RelayWitness>| Ok::<_, Status>(proto::GlobalChangesPage {
            relay_witness: witness.as_ref().map(to_wire_witness), ..Default::default()
        });
        let monotonic = rtdb_effects::system::monotonic();
        let pages = |pages, routed| relayed_globals(futures::stream::iter(pages).boxed(), session.clone(),
            RelayAnchor::sample(&monotonic), Arc::clone(&monotonic), rtdb_effects::system::wall(), routed);
        for bad in [None, Some(past)] {
            let mut relayed = pages(vec![page(Some(open)), page(bad), page(Some(open))], false);
            assert_eq!(relayed.next().await.unwrap().unwrap().relay_witness, None);
            assert!(relayed.next().await.unwrap().is_err());
            assert!(relayed.next().await.is_none());
        }
        let mut routed = pages(vec![page(Some(open))], true);
        assert_eq!(routed.next().await.unwrap().unwrap().relay_witness, Some(to_wire_witness(&open)));
    }

    #[test]
    fn a_final_hop_checks_the_same_witness_as_a_forwarding_hop() {
        use service_step::{MissingRelease, single_witness, unary_delivery};
        for routed in [false, true] {
            assert_eq!(unary_delivery::<u8>(routed, None), Err(MissingRelease));
            assert_eq!(unary_delivery(routed, single_witness(Some(7), true)), Err(MissingRelease));
        }
        assert_eq!(unary_delivery(false, Some(7)), Ok(None));
        assert_eq!(unary_delivery(true, Some(7)), Ok(Some(7)));
    }

    #[test]
    fn ambiguous_or_malformed_peer_witnesses_are_refused() {
        let mut headers = MetadataMap::new();
        assert!(relay_witness(&headers).is_none());
        headers.append(GATEWAY_RELAY_WITNESS_HEADER, "123".parse().unwrap());
        assert!(relay_witness(&headers).is_none());
        let mut headers = MetadataMap::new();
        headers.append(GATEWAY_RELAY_WITNESS_HEADER, "-1/2/30".parse().unwrap());
        assert_eq!(relay_witness(&headers), Some(RelayWitness { floor_us: -1, ceiling_us: 2, deadline_us: 30 }));
        headers.append(GATEWAY_RELAY_WITNESS_HEADER, "1/2/30".parse().unwrap());
        assert!(relay_witness(&headers).is_none());
        let mut headers = MetadataMap::new();
        set_relay_witness(&mut headers, &RelayWitness { floor_us: 1, ceiling_us: 2, deadline_us: 3 }).unwrap();
        assert_eq!(relay_witness(&headers), Some(RelayWitness { floor_us: 1, ceiling_us: 2, deadline_us: 3 }));
    }

    #[test]
    fn read_only_relays_stamp_not_applied_on_bare_peer_errors() {
        for verb in [
            Verb::PlanJoinOrder, Verb::Place, Verb::PlaceCensus, Verb::Changes, Verb::ReadFences,
            Verb::LookupReactionLayout, Verb::LookupReactionLane, Verb::ReadGlobalGenerations, Verb::ObserveTransitions,
            Verb::OwnerCounterPage, Verb::WatchIndexCoverage, Verb::EraseStatus,
            Verb::ReadRecoveryCertificate,
        ] {
            for peer in [Status::unavailable("disconnected"), Status::cancelled("stream reset")] {
                let code = peer.code();
                let error = relayed_reply::<()>(Ok(Err(peer)), relay_effect(verb)).unwrap_err();
                assert_eq!(error.code(), code);
                let refusal = crate::protocol::status::decode_status_refusal(&error).unwrap();
                assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied, "{verb:?}");
            }
        }
    }

    #[test]
    fn lost_write_relay_answers_may_have_applied() {
        let peer = Status::unavailable("disconnected");
        let error = relayed_reply::<()>(Ok(Err(peer)), relay_effect(Verb::Submit)).unwrap_err();
        let refusal = crate::protocol::status::decode_status_refusal(&error).unwrap();
        assert_eq!(refusal.effect(), proto::refusal::Effect::MayHaveApplied);
        assert!(!refusal.appended_nothing);
    }

    #[test]
    fn a_relay_forwards_the_peers_claim_that_it_appended_nothing() {
        let peer = crate::protocol::status::unappended_write_status(unavailable_status("refused before delivery", RefusalEffect::NotApplied));
        let error = relayed_reply::<()>(Ok(Err(peer)), relay_effect(Verb::Submit)).unwrap_err();
        let refusal = crate::protocol::status::decode_status_refusal(&crate::protocol::status::unsettled_write_status(error)).unwrap();
        assert_eq!(refusal.effect(), proto::refusal::Effect::MayHaveApplied);
        assert!(refusal.appended_nothing);
    }

    #[test]
    fn relaying_preserves_the_peers_typed_refusal() {
        let peer = unavailable_status("refused before delivery", RefusalEffect::NotApplied);
        let error = relayed_reply::<()>(Ok(Err(peer)), RefusalEffect::MayHaveApplied).unwrap_err();
        let refusal = crate::protocol::status::decode_status_refusal(&error).unwrap();
        assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
    }

    #[test]
    fn report_work_changes_neither_the_charged_request_nor_peer_cut_admission() {
        let mut plain = proto::ReadRequest { identity: Some(proto::read_request::Identity::ByName(proto::Empty {})), database: "orders".into(), ..Default::default() };
        let mut profiled = proto::ReadRequest { report_work: true, ..plain.clone() };
        let basis = Cut::new([2; 16], 42);
        let mut metadata = MetadataMap::new();
        metadata.insert_bin(READ_INDEX_HEADER, tonic::metadata::MetadataValue::from_bytes(&basis.to_bytes()));
        assert!(profiled.encoded_len() > plain.encoded_len());
        assert_eq!(read_request_bytes(&mut plain), read_request_bytes(&mut profiled));
        assert!(profiled.report_work);
        assert_eq!(peer_read_index(true, &metadata, &DecodedRead::try_from(&plain).unwrap()).unwrap(), peer_read_index(true, &metadata, &DecodedRead::try_from(&profiled).unwrap()).unwrap());
    }

    #[test]
    fn required_feature_headers_are_forwarded_and_refuse_with_the_missing_name() {
        let mut metadata = MetadataMap::new();
        metadata.append(REQUIRE_HEADER, "typed.describe, typed.stage-lease, typed.speculative-read, typed.submit-epochs".parse().unwrap());
        metadata.append(REQUIRE_HEADER, OWNER_RELAY_FEATURE.parse().unwrap());
        require_features(&metadata, true, false, false).unwrap();
        metadata.append(REQUIRE_HEADER, "typed.total-frame, typed.future".parse().unwrap());

        let forwarded = relayed(&metadata, ());
        let error = require_features(forwarded.metadata(), true, false, false).unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        let wire = error.metadata().get_bin("rtdb-error-bin").unwrap().to_bytes().unwrap();
        let detail = rtdb_wire::error::v1::Error::decode(wire).unwrap();
        assert_eq!(detail.feature.as_deref(), Some("typed.future"));
        let refusal = crate::protocol::status::decode_status_refusal(&error).unwrap();
        assert!(matches!(&refusal.reason, Some(Reason::Unsupported(feature)) if feature.feature == "typed.future"));
        assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
    }

    fn require_served_revision(accepted: &ServedRevisions, served: &str) -> Result<(), Status> {
        require(Callee::Data, &Requirement::ServedRevision(accepted.clone()), served, |_| None)
    }

    fn commits(digits: &[char]) -> ServedRevisions {
        ServedRevisions::new(digits.iter().map(|digit| digit.to_string().repeat(40))).unwrap()
    }

    #[test]
    fn a_served_revision_requirement_admits_each_listed_build_and_names_the_one_it_refuses() {
        let (a, b, c) = ("a".repeat(40), "b".repeat(40), "c".repeat(40));
        let upgrade = commits(&['a', 'b']);
        require_served_revision(&upgrade, &a).unwrap();
        require_served_revision(&upgrade, &b).unwrap();
        assert!(require_served_revision(&commits(&['b']), &a).is_err());
        for served in [c.as_str(), ""] {
            let error = require_served_revision(&upgrade, served).unwrap_err();
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
            assert!(error.message().contains(if served.is_empty() { "no stated revision" } else { served }));
            assert!(error.message().contains(&upgrade.to_string()));
            let refusal = crate::protocol::status::decode_status_refusal(&error).unwrap();
            assert!(matches!(&refusal.reason, Some(Reason::Unsupported(feature)) if feature.feature == SERVED_REVISION_FEATURE));
            assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
        }
    }

    #[test]
    fn a_relayed_call_carries_every_served_revision_set_and_the_receiver_judges_each() {
        assert!(advertised_capabilities(false, false, false).features.iter().any(|name| name == SERVED_REVISION_FEATURE));
        let mut metadata = MetadataMap::new();
        metadata.append(REQUIRE_HEADER, format!("typed.describe, {SERVED_REVISION_FEATURE}").parse().unwrap());
        require_features(relayed(&metadata, ()).metadata(), false, false, false).unwrap();

        // No build is both, so one of the two sets refuses in every process that runs this.
        metadata.append(REQUIRE_HEADER, commits(&['a']).to_string().parse().unwrap());
        metadata.append(REQUIRE_HEADER, commits(&['b']).to_string().parse().unwrap());
        let forwarded = relayed(&metadata, ());
        assert_eq!(forwarded.metadata().get_all(REQUIRE_HEADER).iter().count(), 3);
        let error = require_features(forwarded.metadata(), false, false, false).unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);

        let mut malformed = MetadataMap::new();
        malformed.append(REQUIRE_HEADER, format!("{SERVED_REVISION_FEATURE}=abc").parse().unwrap());
        let error = require_features(&malformed, false, false, false).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn an_unmet_requirement_leaves_an_earlier_keyed_write_unsettled() {
        for error in [
            require_served_revision(&commits(&['a']), &"b".repeat(40)).unwrap_err(),
            unmet_requirement_status("typed.future", "A required Data feature is unavailable".into()),
        ] {
            let expected = crate::protocol::status::decode_status_refusal(&error).unwrap().reason;
            let code = error.code();
            let feature = |error: &Status| {
                let wire = error.metadata().get_bin("rtdb-error-bin").unwrap().to_bytes().unwrap();
                rtdb_wire::error::v1::Error::decode(wire).unwrap().feature
            };
            let named = feature(&error);
            let unsettled = crate::protocol::status::unsettled_write_status(error);
            let refusal = crate::protocol::status::decode_status_refusal(&unsettled).unwrap();
            assert_eq!(unsettled.code(), code);
            assert_eq!(refusal.reason, expected);
            assert_eq!(refusal.effect(), proto::refusal::Effect::MayHaveApplied);
            assert_eq!(feature(&unsettled), named);
            assert_eq!(
                rtdb_wire::grpc::decode_status_anomaly(&unsettled).unwrap().effect(),
                rtdb_value::error::OutcomeEffect::MayHaveApplied,
            );
        }
    }

    #[test]
    fn admission_leaves_only_a_keyed_write_unsettled_and_keeps_its_reason() {
        use rtdb_value::error::{Overload, OutcomeEffect};
        let refusals = [
            rtdb_wire::grpc::anomaly(Anomaly::overloaded(Overload::Connections, "The concurrent-call limit is reached")),
            Status::unavailable("The listener is stopping"),
            Status::unauthenticated("Pool requests require their own credentials"),
        ];
        for error in refusals {
            let reason = crate::protocol::status::decode_status_refusal(&status_from_external(error.clone(), RefusalEffect::NotApplied))
                .unwrap().reason;
            for (path, expected) in [
                (data_paths::SUBMIT, proto::refusal::Effect::MayHaveApplied),
                (data_paths::PUBLISH, proto::refusal::Effect::MayHaveApplied),
                (data_paths::PUBLISH_PAGES, proto::refusal::Effect::MayHaveApplied),
                (data_paths::ADMIT_PUBLICATION_PART, proto::refusal::Effect::NotApplied),
                (data_paths::READ, proto::refusal::Effect::NotApplied),
            ] {
                let refused = DataService::refusal(path, error.clone());
                assert_eq!(refused.code(), error.code(), "{path}");
                let refusal = crate::protocol::status::decode_status_refusal(&refused).unwrap();
                assert_eq!(refusal.effect(), expected, "{path}");
                assert_eq!(refusal.reason, reason, "{path}");
                assert_eq!(refusal.appended_nothing, expected == proto::refusal::Effect::MayHaveApplied, "{path}");
                if let Some(anomaly) = rtdb_wire::grpc::decode_status_anomaly(&refused) {
                    assert_eq!(anomaly.effect() == OutcomeEffect::MayHaveApplied, expected == proto::refusal::Effect::MayHaveApplied, "{path}");
                }
            }
        }
    }

    #[tokio::test]
    async fn a_relay_keeps_the_failure_that_ends_the_commands_of_its_client() {
        let commands = futures::stream::iter([Ok(1), Err(invalid_request_status("A malformed command")), Ok(2)]);
        let (forwarded, mut failed) = forwarded_commands(commands);
        assert_eq!(forwarded.collect::<Vec<_>>().await, [1]);
        assert_eq!(failed.try_recv().unwrap().code(), tonic::Code::InvalidArgument);

        let (forwarded, mut failed) = forwarded_commands(futures::stream::iter([Ok(1)]));
        assert_eq!(forwarded.collect::<Vec<_>>().await, [1]);
        assert!(failed.try_recv().is_err());
    }

    #[test]
    fn only_a_peer_can_supply_a_single_certified_head_cut() {
        let basis = Cut::new([2; 16], 42);
        let value = tonic::metadata::MetadataValue::from_bytes(&basis.to_bytes());
        let mut metadata = MetadataMap::new();
        let request = proto::ReadRequest { identity: Some(proto::read_request::Identity::ByName(proto::Empty {})), ..Default::default() };
        assert_eq!(peer_read_index(false, &metadata, &DecodedRead::try_from(&request).unwrap()).unwrap(), None);
        metadata.insert_bin(READ_INDEX_HEADER, value.clone());
        assert!(peer_read_index(false, &metadata, &DecodedRead::try_from(&request).unwrap()).is_err());
        assert_eq!(peer_read_index(true, &metadata, &DecodedRead::try_from(&request).unwrap()).unwrap(), Some(CertifiedCut { basis, signed_cut: None }));
        let replaced = proto::ReadRequest { identity: Some(proto::read_request::Identity::DatabaseId(to_wire(DatabaseId([3; 16])))), ..Default::default() };
        assert!(peer_read_index(true, &metadata, &DecodedRead::try_from(&replaced).unwrap()).is_err());
        let pinned = proto::ReadRequest {
            identity: Some(proto::read_request::Identity::DatabaseId(to_wire(DatabaseId([2; 16])))),
            selector: ReadAt::Exact(43).to_wire(),
            ..Default::default()
        };
        assert!(peer_read_index(true, &metadata, &DecodedRead::try_from(&pinned).unwrap()).is_err());
        let scoped = proto::ReadRequest { writer_epoch: Some(7), ..pinned };
        assert!(peer_read_index(true, &metadata, &DecodedRead::try_from(&scoped).unwrap()).is_err());
        let historical = proto::ReadRequest { selector: ReadAt::Exact(40).to_wire(), ..scoped };
        let decoded = DecodedRead::try_from(&historical).unwrap();
        assert_eq!(peer_read_index(true, &metadata, &decoded).unwrap().unwrap().basis, Cut::new([2; 16], 40));
        let foreign = proto::ReadRequest { identity: Some(proto::read_request::Identity::DatabaseId(to_wire(DatabaseId([3; 16])))), ..historical };
        assert!(peer_read_index(true, &metadata, &DecodedRead::try_from(&foreign).unwrap()).is_err());
        let speculative = proto::ReadRequest {
            identity: Some(proto::read_request::Identity::DatabaseId(to_wire(DatabaseId([2; 16])))),
            selector: ReadAt::Speculative.to_wire(),
            ..Default::default()
        };
        assert!(peer_read_index(true, &metadata, &DecodedRead::try_from(&speculative).unwrap()).is_err());
        let mut writer_only = DecodedRead::try_from(&request).unwrap();
        writer_only.describes = true;
        assert!(peer_read_index(true, &metadata, &writer_only).is_err());
        let signed = proto::SignedCut::default();
        metadata.insert_bin(READ_INDEX_SIGNED_CUT_HEADER, tonic::metadata::MetadataValue::from_bytes(&signed.encode_to_vec()));
        assert!(peer_read_index(true, &metadata, &DecodedRead::try_from(&request).unwrap()).is_err());
        let request = proto::ReadRequest { signed_cut: Some(Default::default()), ..request };
        assert_eq!(peer_read_index(true, &metadata, &DecodedRead::try_from(&request).unwrap()).unwrap(), Some(CertifiedCut { basis, signed_cut: Some(signed) }));
        metadata.append_bin(READ_INDEX_HEADER, value);
        assert!(peer_read_index(true, &metadata, &DecodedRead::try_from(&request).unwrap()).is_err());
    }

    #[test]
    fn read_and_writer_calls_can_be_relayed_and_directory_calls_are_ordinary() {
        for path in [
            data_paths::SUBMIT, data_paths::ADMIT_PUBLICATION_PART, data_paths::PUBLISH, data_paths::PUBLISH_PAGES, data_paths::ABANDON,
            data_paths::ERASE_STATUS, data_paths::READ_RECOVERY_CERTIFICATE, data_paths::PIN_FEED, data_paths::RELEASE_FEED_PIN,
            data_paths::READ_PIN_REGISTER, data_paths::HANDOFF, data_paths::RAISE_FLOOR, data_paths::READ_INDEX,
        ] {
            assert_eq!(DataService::route(path), Some(Route::Writer), "{path}");
        }
        for path in [
            data_paths::SEALED_READ, data_paths::PENDING_ROW_DUES, data_paths::REACTION_DEBT,
            data_paths::RETAINED_FOOTPRINT, data_paths::RESTORABLE_FLOORS, data_paths::RETAINED_FLOOR, data_paths::LOGICAL_CENSUS,
            data_paths::CAPABILITIES,
        ] {
            assert_eq!(DataService::route(path), Some(Route::Ordinary), "{path}");
        }
        assert_eq!(DataService::route(data_paths::CHANGES), Some(Route::OwnerChanges));
        assert_eq!(DataService::route(data_paths::SEALED_CHANGES), Some(Route::OwnerSealedChanges));
        assert_eq!(DataService::route(data_paths::READ), Some(Route::Read));
        assert_eq!(DataService::route(data_paths::PLAN_JOIN_ORDER), Some(Route::Read));
        assert_eq!(DataService::route(data_paths::PLACE), Some(Route::Read));
        assert_eq!(DataService::route("/rtdb.data.v1.Data/NoSuchMethod"), None);
        assert_eq!(DataService::route("/rtdb.cell.v1.Cell/Heads"), None);
    }

    #[test]
    fn an_origin_via_another_pool_admits_only_owner_scoped_changes() {
        for path in [data_paths::READ, data_paths::SUBMIT, "/rtdb.cell.v1.Cell/Watch"] {
            assert!(!matches!(DataService::route(path), Some(Route::OwnerChanges | Route::OwnerSealedChanges)));
        }
        for path in [data_paths::CHANGES, data_paths::SEALED_CHANGES] {
            assert!(matches!(DataService::route(path), Some(Route::OwnerChanges | Route::OwnerSealedChanges)));
            assert_eq!(require_owner_scope(true, false).unwrap_err().code(), tonic::Code::PermissionDenied);
            require_owner_scope(true, true).unwrap();
        }
        require_owner_scope(false, false).unwrap();
    }

    #[test]
    fn retired_escrow_reads_have_no_data_route() {
        assert_eq!(DataService::route("/rtdb.data.v1.Data/ReadEscrowCharge"), None);
        assert_eq!(DataService::route("/rtdb.data.v1.Data/RecoverEscrowReceipt"), None);
    }

    #[test]
    fn an_unknown_data_method_is_unimplemented_with_a_typed_refusal() {
        let response = unimplemented();
        let code = response.headers().get("grpc-status").expect("grpc-status");
        assert_eq!(code, (tonic::Code::Unimplemented as i32).to_string().as_str());
        assert!(response.headers().contains_key("grpc-status-details-bin"), "the refusal rides in the status details");
    }

    #[test]
    fn a_binding_minter_opens_its_exact_address_under_its_write_label() {
        use rtdb_value::{scope::{ScopeFilter, WriteLabels}, place::row_key};

        let binding = rtdb_typed::erase::binding::table();
        let other = rtdb_typed::model::TableName::new("app", "rows").unwrap();
        let write_scope = ScopeFilter::PublicOnly.for_decision()
            .with_write_labels(WriteLabels::Only([b"singleton".to_vec()].into()));
        let read_scope = ScopeFilter::Unrestricted.for_decision()
            .with_write_labels(WriteLabels::Only(Default::default()));
        let key = row_key(b"singleton", &[7; 32]);
        assert!(binds_unit(&binding, &key, &write_scope));
        assert!(!binds_unit(&binding, &key, &read_scope));
        assert!(!binds_unit(&other, &key, &write_scope));
        assert!(!binds_unit(&binding, &row_key(b"other", &[7; 32]), &write_scope));
        assert!(!binds_unit(&binding, &row_key(b"singleton", &[7; 31]), &write_scope));
    }

    #[test]
    fn place_reply_unit_prefix_is_the_cell_or_the_home_prefix() {
        use rtdb_value::key_id::HOME_UNIT_PREFIX;

        for (cell, expected_cell, expected_prefix) in [
            (Cell::Home, None, HOME_UNIT_PREFIX),
            (Cell::At(0), Some(0), 0),
            (Cell::At(7), Some(7), 7),
            (Cell::At(u64::MAX), Some(u64::MAX), u64::MAX),
        ] {
            let reply = place_reply(cell);
            let decoded = proto::PlaceReply::decode(reply.encode_to_vec().as_slice()).unwrap();
            assert_eq!((decoded.cell, decoded.unit_prefix), (expected_cell, Some(expected_prefix)));
        }
    }

    #[test]
    fn owner_relay_is_negotiated_only_where_both_feed_handlers_are_available() {
        let mut metadata = MetadataMap::new();
        metadata.append(REQUIRE_HEADER, OWNER_RELAY_FEATURE.parse().unwrap());
        for (path, route) in [
            (data_paths::CHANGES, Route::OwnerChanges),
            (data_paths::SEALED_CHANGES, Route::OwnerSealedChanges),
        ] {
            assert!(rtdb_adapter_api::pool_relay::owner_feed_path(path));
            assert_eq!(DataService::route(path), Some(route));
        }

        for owner_counters in [false, true] {
            let reply = advertised_capabilities(true, false, owner_counters);
            let wire = proto::Capabilities::decode(reply.encode_to_vec().as_slice()).unwrap();
            assert_eq!(wire.features.iter().filter(|name| name.as_str() == OWNER_RELAY_FEATURE).count(), 1);
            require_features(&metadata, true, false, owner_counters).unwrap();

            let reply = advertised_capabilities(false, false, owner_counters);
            assert!(reply.features.iter().all(|name| name != OWNER_RELAY_FEATURE));
            let error = require_features(&metadata, false, false, owner_counters).unwrap_err();
            let refusal = crate::protocol::status::decode_status_refusal(&error).unwrap();
            assert!(matches!(&refusal.reason, Some(Reason::Unsupported(feature)) if feature.feature == OWNER_RELAY_FEATURE));
            assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
        }
    }

    #[test]
    fn family_relay_requires_the_target_member_listener() {
        let mut metadata = MetadataMap::new();
        metadata.append(REQUIRE_HEADER, FAMILY_RELAY_FEATURE.parse().unwrap());
        for path in [data_paths::FAMILY_MEMBER_PAGE, data_paths::DESCENDANT_BINDING_PROBE] {
            assert_eq!(DataService::route(path), Some(Route::FamilyMember));
            assert_eq!(rtdb_adapter_api::pool_relay::authorized_pool_feature(path), Some(FAMILY_RELAY_FEATURE));
        }
        require_features(&metadata, false, true, false).unwrap();
        assert!(advertised_capabilities(false, true, false).features.iter().any(|name| name == FAMILY_RELAY_FEATURE));
        assert!(advertised_capabilities(true, false, false).features.iter().all(|name| name != FAMILY_RELAY_FEATURE));
        let error = require_features(&metadata, true, false, false).unwrap_err();
        let refusal = crate::protocol::status::decode_status_refusal(&error).unwrap();
        assert!(matches!(&refusal.reason, Some(Reason::Unsupported(feature)) if feature.feature == FAMILY_RELAY_FEATURE));
        assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
    }

    #[test]
    fn capabilities_publish_the_home_unit_prefix() {
        use rtdb_value::key_id::HOME_UNIT_PREFIX;

        let reply = verbs::capabilities();
        let decoded = proto::Capabilities::decode(reply.encode_to_vec().as_slice()).unwrap();
        assert!(decoded.features.iter().any(|name| name == "units.home-prefix"));
        assert_eq!(decoded.home_unit_prefix, Some(HOME_UNIT_PREFIX));
    }

    #[test]
    fn ranked_read_and_change_requirements_reach_direct_and_relayed_owners() {
        let required = "typed.delete-before-image,typed.change-projection,typed.change-transition,typed.vector-closed-distance";
        for owner in [false, true] {
            let reply = advertised_capabilities(owner, false, false);
            let decoded = proto::Capabilities::decode(reply.encode_to_vec().as_slice()).unwrap();
            let mut metadata = MetadataMap::new();
            metadata.append(REQUIRE_HEADER, required.parse().unwrap());
            if owner {
                metadata.append(REQUIRE_HEADER, OWNER_RELAY_FEATURE.parse().unwrap());
            }
            let forwarded = relayed(&metadata, ());
            for name in required.split(',') {
                assert_eq!(decoded.features.iter().filter(|feature| feature.as_str() == name).count(), 1);
                assert!(forwarded.metadata().get_all(REQUIRE_HEADER).iter()
                    .any(|value| value.to_str().unwrap().split(',').any(|feature| feature == name)));
            }
            require_features(forwarded.metadata(), owner, false, false).unwrap();
        }
    }

    #[test]
    fn capabilities_publish_named_global_changes() {
        assert_eq!(DataService::route(data_paths::SUBSCRIBE_GLOBAL_CHANGES), Some(Route::Read));
        assert!(verbs::data_features().iter().any(|name| name == "typed.named-global-changes"));
    }

    #[test]
    fn capabilities_publish_reaction_lane_lookup() {
        assert_eq!(DataService::route(data_paths::LOOKUP_REACTION_LANE), Some(Route::Read));
        assert!(verbs::data_features().iter().any(|name| name == rtdb_adapter_api::typed::changes::keyed::FIRING_LOOKUP_FEATURE));
        assert!(verbs::data_features().iter().any(|name| name == rtdb_adapter_api::typed::changes::keyed::MEMBER_START_FEATURE));
    }

    #[test]
    fn capabilities_publish_reaction_debt() {
        assert_eq!(DataService::route(data_paths::REACTION_DEBT), Some(Route::Ordinary));
        assert!(verbs::data_features().iter().any(|name| name == rtdb_adapter_api::typed::changes::keyed::DEBT_FEATURE));
    }

    #[test]
    fn capabilities_publish_keyed_reactions() {
        use rtdb_adapter_api::typed::changes::keyed::FEATURE;

        let reply = verbs::capabilities();
        let decoded = proto::Capabilities::decode(reply.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded.features.iter().filter(|name| name.as_str() == FEATURE).count(), 1);
    }

    fn erase() -> SubmitRequest {
        SubmitRequest {
            database_id: to_wire(rtdb_value::coord::DatabaseId([9; 16])),
            retry_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(bytes::Bytes::from_static(&[5; 16]))) }),
            mutations: vec![proto::Mutation {
                bound_debits: Vec::new(),
                op: Some(proto::mutation::Op::Erase(proto::EraseUnits {
                    generation_units: vec![], units: vec![bytes::Bytes::from_static(b"subject-unit")],
                    permit_digest: bytes::Bytes::from_static(&[7; 32]),
                    spared: Some(proto::erase_units::Spared::NoHold(proto::Empty {})),
                    requested_micros: None, listed: Some(1),
                })),
            }],
            within: Some(proto::HistoryWindow::open()), bound: Some(proto::submit_request::Bound::of(None)), incarnation: Some(proto::submit_request::Incarnation::of(None)), ..Default::default()
        }
    }

    fn erases_only(request: &SubmitRequest) -> bool {
        DecodedSubmit::decode(request, request.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26))
            .is_ok_and(|decoded| decoded.required_rights().contains(Right::Erase) && !decoded.required_rights().contains(Right::Write))
    }

    /// Pool ingress retries a submit session refused `rtdb/suspended` with an erasure wake only when its first submit
    /// asks only erasure; a write or a mixed submit keeps the refusal.
    #[test]
    fn a_suspended_submit_session_wakes_for_erasure_only_on_an_erase_only_first_submit() {
        assert!(erases_only(&erase()));
        let mut mixed = erase();
        mixed.mutations.push(proto::Mutation { bound_debits: Vec::new(), op: Some(proto::mutation::Op::DeleteRow(proto::Delete { row: Some(proto::RowId {
            table: Some(proto::Table { schema: "app".into(), name: "notes".into() }),
            id: bytes::Bytes::from_static(b"a"), place: bytes::Bytes::from_static(b"tenant"),
        }), units: Vec::new() })) });
        assert!(!erases_only(&mixed), "an erase beside a delete is a write");
        let write = SubmitRequest { mutations: vec![mixed.mutations[1].clone()], ..erase() };
        assert!(!erases_only(&write), "a write never wakes a suspended database");
        assert!(!erases_only(&SubmitRequest { mutations: Vec::new(), ..erase() }), "a submit with no mutation erases nothing");
    }

    /// The defect 8638548935 left: a submit with no primary mutation whose alternative erases only is the erasure kind
    /// at the writer (`transact_kind`), so pool ingress must wake a parked suspended database for it, or the suspension
    /// refuses an erasure it would record.
    #[test]
    fn an_erase_only_alternative_with_no_primary_mutation_wakes_a_suspended_database_for_erasure() {
        let table = proto::Table { schema: "app".into(), name: "notes".into() };
        let absent = proto::Guard { guard: Some(proto::guard::Guard::Absent(proto::Predicate {
            table: Some(table.clone()), places: vec![bytes::Bytes::from_static(b"tenant")], ..Default::default()
        })), answer_recipe: Default::default() };
        let alternative = |on_false| SubmitRequest {
            mutations: Vec::new(),
            alternative: Some(proto::Alternative {
                condition: Some(proto::alternative::Condition::Guards(proto::AssertionGroup { guards: vec![absent.clone()] })),
                on_false,
            }),
            ..erase()
        };
        assert!(erases_only(&alternative(erase().mutations)));
        let delete = proto::Mutation { bound_debits: Vec::new(), op: Some(proto::mutation::Op::DeleteRow(proto::Delete { row: Some(proto::RowId {
            table: Some(table), id: bytes::Bytes::from_static(b"a"), place: bytes::Bytes::from_static(b"tenant"),
        }), units: Vec::new() })) };
        assert!(!erases_only(&alternative(vec![delete])), "an alternative that writes never wakes it");
        assert!(!erases_only(&alternative(Vec::new())), "a submit with no mutation erases nothing");
    }

    #[tokio::test]
    async fn structural_epochs_at_read_and_submit_cuts() {
        use std::{
            collections::BTreeMap,
            convert::Infallible,
            future::Future,
            net::SocketAddr,
            pin::Pin,
            task::{Context, Poll},
        };
        use rtdb_auth::{AuthConfig, Authenticator, Method, MethodRule, PolicyGrant, RightSet};
        use rtdb_cell::seat::Seat;
        use rtdb_cell_due::due_store::DueStore;
        use rtdb_database::{
            attached::{AttachmentGeneration, LocalAttachment, LocalCatalog},
            serving::{AttachmentAccess, HostedDatabase, ServingAttachment},
        };
        use rtdb_grpc::{admission::AdmissionLayer, origin::RequestOrigin, router::GrpcPathRouter};
        use rtdb_typed::{
            model::{TableDef, TableName},
            submit::{Mutation, PutRow, Submit},
        };
        use rtdb_value::{coord::LogId, timestamp::Timestamp};
        use tokio_util::sync::CancellationToken;
        use tonic::body::Body;
        use tower::Service;
        use uuid::Uuid;
        use crate::cell::test_support::hosted_cell::HostedCell;

        struct OneAttachment {
            name: String,
            generation: Arc<AttachmentGeneration>,
            placed: HostedDatabase,
            cancellation: CancellationToken,
        }
        impl LocalAttachment for OneAttachment {
            fn name(&self) -> &str { &self.name }
            fn attachment_generation(&self) -> &Arc<AttachmentGeneration> { &self.generation }
            fn cancel(&self) { self.cancellation.cancel(); }
        }
        impl ServingAttachment for OneAttachment {
            fn placed(&self) -> &HostedDatabase { &self.placed }
        }

        #[derive(Clone)]
        struct LocalGrpcChannel {
            router: GrpcPathRouter,
        }
        impl Service<http::Request<Body>> for LocalGrpcChannel {
            type Response = http::Response<Body>;
            type Error = Infallible;
            type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

            fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                <GrpcPathRouter as Service<http::Request<Body>>>::poll_ready(&mut self.router, cx)
            }

            fn call(&mut self, mut req: http::Request<Body>) -> Self::Future {
                let mut origin = RequestOrigin::default();
                origin.remote = Some(SocketAddr::from(([127, 0, 0, 1], 9)));
                req.extensions_mut().insert(origin);
                req.headers_mut().insert("authorization", "Basic cnRkYjo=".parse().unwrap());
                self.router.call(req)
            }
        }

        let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
        let registers = DueStore::in_memory();
        let db_id = DatabaseId([42u8; 16]);
        let db_uuid = Uuid::from_bytes(db_id.0);
        cell.create(db_uuid).await;
        let logs = cell.logs().with_storage(cell.storage().reattached(|ports| {
            ports.row_deadline_store = Some(registers.deadlines().clone());
            ports.census_fence_reader = Some(Arc::new(registers.control_records()));
        }));
        let seat = Seat::new(logs.writer(db_uuid, 1).await.unwrap());
        let placed = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory))
            .with_attachment_access(AttachmentAccess::Open);

        let catalog = Arc::new(LocalCatalog::<OneAttachment>::new());
        let generation = Arc::new(AttachmentGeneration { database: db_uuid.into(), writer_epoch: 1 });
        catalog
            .insert_open(Arc::new(OneAttachment {
                name: "orders".into(),
                generation,
                placed,
                cancellation: CancellationToken::new(),
            }))
            .unwrap();

        let service = DataService::new(
            catalog,
            rtdb_effects::system::monotonic(),
            rtdb_effects::system::wall(),
            DataRoutes::Catalog,
            None,
            Duration::from_secs(300),
        );
        let authenticator = Authenticator::open(
            AuthConfig::UserList {
                users: BTreeMap::new(),
                rules: vec![MethodRule::any(Method::Trust)],
                grants: [(
                    "rtdb".to_owned(),
                    [("orders".to_owned(), PolicyGrant::rights(RightSet::DATABASE_ALL))].into(),
                )]
                .into(),
            },
            Arc::clone(&cell.memory),
            rtdb_effects::system::monotonic(),
            None,
        )
        .await
        .unwrap();
        let admission = AdmissionLayer::new(
            authenticator,
            None,
            &cell.memory,
            rtdb_effects::system::monotonic(),
            rtdb_effects::system::wall(),
            CancellationToken::new(),
            16,
        );
        let mut router = GrpcPathRouter::new(rtdb_effects::system::monotonic());
        router.register_admitted(admission.admit(service));
        let mut client = DataClient::new(LocalGrpcChannel { router });

        // `app.grants` declares the partitioned domain `grants`, by its rows' keys and their `holder` values.
        const PLACE: &[u8] = b"p";
        let grants_table = TableName::new("app", "grants").unwrap();
        let holder_bucket = |holder: &str| rtdb_tx::adapter::DomainBucket::of_value("holder", &rtdb_value::value::Value::Utf8(holder.into()))
            .unwrap().index() as u32;
        let row_bucket = |id: &[u8]| rtdb_tx::adapter::DomainBucket::of_row(&rtdb_value::place::row_key(PLACE, id)).index() as u32;
        let alice = holder_bucket("alice");
        let bob = (0u32..500).map(|n| holder_bucket(&format!("bob-{n}")))
            .find(|bucket| *bucket != alice && *bucket != row_bucket(b"g1"))
            .unwrap();
        let expect = |catalog: Option<u64>, domains: &[(u32, Option<u64>)]| proto::EpochExpectation {
            catalog,
            erasure: None,
            domains: domains.iter().map(|&(bucket, epoch)| proto::DomainExpectation { domain: "grants".into(), bucket: Some(bucket), epoch }).collect(),
        };
        let read = |at: Option<u64>, expect_epochs: proto::EpochExpectation| Request::new(proto::ReadRequest {
            database: "orders".into(),
            identity: Some(proto::read_request::Identity::DatabaseId(to_wire(db_id))),
            selector: at.map(proto::read_request::Selector::At),
            expect_epochs: Some(expect_epochs),
            ..Default::default()
        });
        let mismatch_of = |refusal: proto::Refusal| {
            assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
            match refusal.reason {
                Some(proto::refusal::Reason::EpochMismatch(mismatch)) => mismatch,
                other => panic!("expected an epoch mismatch, got {other:?}"),
            }
        };
        let refused = |status: Status| {
            assert_eq!(status.code(), tonic::Code::FailedPrecondition);
            mismatch_of(crate::protocol::status::decode_status_refusal(&status).unwrap())
        };
        async fn first_page(response: Response<tonic::Streaming<proto::ReadReply>>) -> proto::ReadPage {
            let mut stream = response.into_inner();
            let first = stream.message().await.unwrap().unwrap();
            while stream.message().await.unwrap().is_some() {}
            match first.outcome {
                Some(proto::read_reply::Outcome::Page(page)) => page,
                other => panic!("expected a page, got {other:?}"),
            }
        }
        async fn submitted(client: &mut DataClient<LocalGrpcChannel>, body: SubmitRequest) -> proto::submit_reply::Outcome {
            let replies = client.submit(Request::new(futures::stream::once(std::future::ready(body)))).await.unwrap();
            let mut replies = replies.into_inner();
            let mut last = None;
            while let Some(reply) = replies.message().await.unwrap() {
                if !matches!(reply.outcome, Some(proto::submit_reply::Outcome::Decided(_))) {
                    last = reply.outcome;
                }
            }
            last.expect("a final submit outcome")
        }
        let submit = |retry: u8, ops: Vec<Mutation>| Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(db_id).bytes(),
            retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([retry.max(1); 16]).unwrap(),
            guards: vec![],
            ops,
            alternative: None,
            within: None,
        };
        let put = |id: &[u8], holder: &str| Mutation::Put {
            table: grants_table.clone(),
            row: PutRow {
                id: id.to_vec(), place: PLACE.to_vec(), units: Default::default(), valid_from: None, valid_to: None, expires: None,
                columns: BTreeMap::from([("holder".to_owned(), rtdb_typed::submit::Term::Value(rtdb_typed::model::Value::Utf8(holder.into())))]),
                bound_debits: Default::default(),
            },
        };
        let body = |submit: &Submit| {
            rtdb_adapter_api::typed::submit_to_wire(submit, db_id, "orders", None, None).unwrap()
        };

        // A guessed expectation learns the intrinsic epochs in one round trip, naming exactly the entry that differed.
        let learned = refused(client.read(read(None, expect(Some(u64::MAX), &[]))).await.err().unwrap());
        assert_eq!(
            rtdb_adapter_api::typed::epochs::epoch_mismatch_from_wire(&learned).unwrap().mismatch.changed,
            rtdb_value::epochs::EpochChange { catalog: true, erasure: false, domains: vec![] },
        );
        assert_eq!(learned.cut.as_ref().map(|cut| cut.database_id.as_ref()), Some(db_id.0.as_slice()));
        assert!(!learned.history_truncated);
        let base = learned.observed.unwrap();

        // No table declares `grants` yet: observing it answers no epoch, and expecting one is refused Unsupported; neither
        // answers a default epoch.
        let observed = first_page(client.read(read(None, expect(None, &[(alice, None)]))).await.unwrap()).await;
        assert_eq!(learned.cut, observed.cut);
        assert!(observed.witnessed_hi_micros.is_some_and(|hi| hi >= 100));
        assert_eq!(observed.epochs.unwrap().domains[0].epoch, None);
        let undeclared = client.read(read(None, expect(None, &[(alice, Some(0))]))).await.err().unwrap();
        assert_eq!(undeclared.code(), tonic::Code::Unimplemented);
        let refusal = crate::protocol::status::decode_status_refusal(&undeclared).unwrap();
        assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
        assert!(matches!(refusal.reason, Some(proto::refusal::Reason::Unsupported(_))), "{refusal:?}");

        // Declaring the domain advances the catalog and every bucket of the domain once.
        let definition = Mutation::Define(TableDef {
            table: grants_table.clone(),
            columns: vec![rtdb_typed::model::ColumnDef { name: "holder".into(), ty: rtdb_typed::model::ColumnType::Utf8, nullable: true, backfill: None }],
            indexes: vec![], valid_mode: false.into(), expires: false, place_by: None,
            domain: Some(rtdb_value::domain::DomainDecl {
                name: rtdb_value::domain::DomainName::new("grants").unwrap(), partition: Some(vec!["holder".into()]),
            }),
        });
        match submitted(&mut client, body(&submit(1, vec![definition]))).await {
            proto::submit_reply::Outcome::Applied(_) => {}
            other => panic!("the declaring submit applies, got {other:?}"),
        }
        let declared = first_page(client.read(read(None, expect(Some(base.catalog.unwrap() + 1), &[(alice, None), (bob, None)]))).await.unwrap()).await;
        assert_eq!(declared.epochs.as_ref().unwrap().domains.iter().map(|domain| domain.epoch).collect::<Vec<_>>(), vec![Some(1), Some(1)]);
        let before = declared.cut.unwrap().position.unwrap();
        let current = expect(None, &[(alice, Some(1))]);

        // A put advances the bucket of its row and of its holder alice.
        let guarded = |retry| SubmitRequest {
            expect_epochs: Some(current.clone()),
            ..body(&submit(retry, vec![put(b"g1", "alice")]))
        };
        let applied = match submitted(&mut client, guarded(2)).await {
            proto::submit_reply::Outcome::Applied(applied) => applied,
            other => panic!("the put applies, got {other:?}"),
        };

        // A stale read is refused with the observed epochs, its evaluated cut, and exactly alice's entry as changed.
        let stale = refused(client.read(read(None, current.clone())).await.err().unwrap());
        assert_eq!(
            rtdb_adapter_api::typed::epochs::epoch_mismatch_from_wire(&stale).unwrap().mismatch.changed,
            rtdb_value::epochs::EpochChange { catalog: false, erasure: false, domains: vec![0] },
        );
        assert_eq!(stale.expected.as_ref(), Some(&current));
        assert_eq!(stale.cut, applied.cut);
        assert!(!stale.history_truncated);
        let after = stale.observed.unwrap();
        assert_eq!(after.domains[0].epoch, Some(2));

        // Bob's bucket is isolated from alice's grant, and a read at the earlier cut checks that cut's epochs.
        let isolated = first_page(client.read(read(None, expect(None, &[(bob, Some(1))]))).await.unwrap()).await;
        assert_eq!(isolated.epochs.unwrap().domains[0].epoch, Some(1));
        match submitted(&mut client, guarded(2)).await {
            proto::submit_reply::Outcome::Applied(replayed) => assert_eq!((&replayed.cut, applied.replayed, replayed.replayed), (&applied.cut, false, true)),
            other => panic!("expected receipt replay, got {other:?}"),
        }
        let proto::submit_reply::Outcome::Refusal(refusal) = submitted(&mut client, guarded(3)).await else {
            panic!("a stale grant bucket must refuse the fresh submit");
        };
        let mismatch = mismatch_of(refusal);
        assert_eq!(mismatch.observed, Some(after));
        assert_eq!(rtdb_adapter_api::typed::epochs::epoch_mismatch_from_wire(&mismatch).unwrap().mismatch.changed.domains, vec![0]);
        let mut partial = guarded(3);
        partial.expect_epochs = Some(expect(base.catalog, &[(alice, Some(1)), (bob, None)]));
        let proto::submit_reply::Outcome::Refusal(refusal) = submitted(&mut client, partial).await else {
            panic!("a partial expectation cannot omit a checked mismatch");
        };
        let mismatch = mismatch_of(refusal);
        assert_eq!(rtdb_adapter_api::typed::epochs::epoch_mismatch_from_wire(&mismatch).unwrap().mismatch.changed,
            rtdb_value::epochs::EpochChange { catalog: true, erasure: false, domains: vec![0] });
        assert_eq!(mismatch.observed.unwrap().domains[1].epoch, Some(1));
        let historical = first_page(client.read(read(Some(before), current)).await.unwrap()).await;
        assert_eq!(historical.witnessed_hi_micros, None);
        assert_eq!(historical.epochs.unwrap().domains[0].epoch, Some(1));

        // The refreshed expectation hits at the applied cut.
        let refreshed = first_page(client.read(read(None, expect(None, &[(alice, Some(2))]))).await.unwrap()).await;
        let answered = refreshed.cut.unwrap().position.unwrap();
        assert_eq!(answered, applied.cut.unwrap().position.unwrap());

        // A head read that 129 later advances overtake before its epochs are checked: the head that answered it still
        // knows them, while a new read at that now historical cut finds them retired.
        let overtaken = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory))
            .with_attachment_access(AttachmentAccess::Open)
            .adapter_read_columnar(
                Vec::new(), None, rtdb_database::feeds::AdapterReadEvidence::None, &rtdb_value::scope::ScopeFilter::Unrestricted,
                &CancellationToken::new(), false,
            ).await.unwrap();
        assert_eq!(overtaken.rows.cut.basis.position(), answered);
        for retry in 4..4 + 129u8 {
            match submitted(&mut client, body(&submit(retry, vec![put(&[retry], "alice")]))).await {
                proto::submit_reply::Outcome::Applied(_) => {}
                other => panic!("the put applies, got {other:?}"),
            }
        }
        let checked = crate::protocol::epochs::expectation(Some(&expect(None, &[(alice, Some(2))]))).unwrap().unwrap();
        let kept = overtaken.epochs.check_at(rtdb_value::coord::Version(answered), &checked).unwrap().unwrap();
        assert_eq!(kept.domains, vec![Some(2)]);
        let retired = client.read(read(Some(answered), expect(None, &[(alice, Some(2))]))).await.err().unwrap();
        let refusal = crate::protocol::status::decode_status_refusal(&retired).unwrap();
        assert!(matches!(refusal.reason, Some(proto::refusal::Reason::CutRetired(_))), "{refusal:?}");
        let observing = first_page(client.read(read(Some(answered), expect(None, &[(alice, None)]))).await.unwrap()).await;
        assert_eq!((observing.cut.unwrap().position.unwrap(), observing.epochs), (answered, None));
        let truncated_mismatch = refused(client.read(read(None, expect(None, &[(alice, Some(2))]))).await.err().unwrap());
        assert!(truncated_mismatch.history_truncated);
        assert!(truncated_mismatch.cut.as_ref().is_some_and(|cut| cut.position > Some(answered)));
        drop(seat);
    }

    #[tokio::test]
    async fn a_read_epoch_mismatch_short_circuits_before_query_scan_and_page_io() {
        use std::{
            collections::BTreeMap,
            convert::Infallible,
            future::Future,
            net::SocketAddr,
            pin::Pin,
            task::{Context, Poll},
        };
        use rtdb_auth::{AuthConfig, Authenticator, Method, MethodRule, PolicyGrant, RightSet};
        use rtdb_cell::seat::Seat;
        use rtdb_cell_due::due_store::DueStore;
        use rtdb_database::{
            attached::{AttachmentGeneration, LocalAttachment, LocalCatalog},
            serving::{AttachmentAccess, CommittedReadOutcome, HostedDatabase, ServingAttachment},
        };
        use rtdb_grpc::{admission::AdmissionLayer, origin::RequestOrigin, router::GrpcPathRouter};
        use rtdb_typed::{
            filter::Predicate,
            model::{TableDef, TableName},
            query::{Projection, Query, Shape},
            submit::{Mutation, PutRow, Submit},
        };
        use rtdb_value::{coord::LogId, timestamp::Timestamp};
        use tokio_util::sync::CancellationToken;
        use tonic::body::Body;
        use tower::Service;
        use uuid::Uuid;
        use crate::cell::test_support::hosted_cell::HostedCell;

        struct OneAttachment {
            name: String,
            generation: Arc<AttachmentGeneration>,
            placed: HostedDatabase,
            cancellation: CancellationToken,
        }
        impl LocalAttachment for OneAttachment {
            fn name(&self) -> &str { &self.name }
            fn attachment_generation(&self) -> &Arc<AttachmentGeneration> { &self.generation }
            fn cancel(&self) { self.cancellation.cancel(); }
        }
        impl ServingAttachment for OneAttachment {
            fn placed(&self) -> &HostedDatabase { &self.placed }
        }

        #[derive(Clone)]
        struct LocalGrpcChannel {
            router: GrpcPathRouter,
        }
        impl Service<http::Request<Body>> for LocalGrpcChannel {
            type Response = http::Response<Body>;
            type Error = Infallible;
            type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

            fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                <GrpcPathRouter as Service<http::Request<Body>>>::poll_ready(&mut self.router, cx)
            }

            fn call(&mut self, mut req: http::Request<Body>) -> Self::Future {
                let mut origin = RequestOrigin::default();
                origin.remote = Some(SocketAddr::from(([127, 0, 0, 1], 9)));
                req.extensions_mut().insert(origin);
                req.headers_mut().insert("authorization", "Basic cnRkYjo=".parse().unwrap());
                self.router.call(req)
            }
        }

        let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
        let registers = DueStore::in_memory();
        let db_id = DatabaseId([43u8; 16]);
        let db_uuid = Uuid::from_bytes(db_id.0);
        cell.create(db_uuid).await;
        let logs = cell.logs().with_storage(cell.storage().reattached(|ports| {
            ports.row_deadline_store = Some(registers.deadlines().clone());
            ports.census_fence_reader = Some(Arc::new(registers.control_records()));
        }));
        let seat = Seat::new(logs.writer(db_uuid, 1).await.unwrap());
        let placed = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory))
            .with_attachment_access(AttachmentAccess::Open);
        let direct = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory))
            .with_attachment_access(AttachmentAccess::Open);

        let catalog = Arc::new(LocalCatalog::<OneAttachment>::new());
        let generation = Arc::new(AttachmentGeneration { database: db_uuid.into(), writer_epoch: 1 });
        catalog
            .insert_open(Arc::new(OneAttachment {
                name: "orders".into(),
                generation,
                placed,
                cancellation: CancellationToken::new(),
            }))
            .unwrap();

        let service = DataService::new(
            catalog,
            rtdb_effects::system::monotonic(),
            rtdb_effects::system::wall(),
            DataRoutes::Catalog,
            None,
            Duration::from_secs(300),
        );
        let authenticator = Authenticator::open(
            AuthConfig::UserList {
                users: BTreeMap::new(),
                rules: vec![MethodRule::any(Method::Trust)],
                grants: [(
                    "rtdb".to_owned(),
                    [("orders".to_owned(), PolicyGrant::rights(RightSet::DATABASE_ALL))].into(),
                )]
                .into(),
            },
            Arc::clone(&cell.memory),
            rtdb_effects::system::monotonic(),
            None,
        )
        .await
        .unwrap();
        let admission = AdmissionLayer::new(
            authenticator,
            None,
            &cell.memory,
            rtdb_effects::system::monotonic(),
            rtdb_effects::system::wall(),
            CancellationToken::new(),
            16,
        );
        let mut router = GrpcPathRouter::new(rtdb_effects::system::monotonic());
        router.register_admitted(admission.admit(service));
        let mut client = DataClient::new(LocalGrpcChannel { router });

        const PLACE: &[u8] = b"p";
        let grants_table = TableName::new("app", "grants").unwrap();
        let missing_table = TableName::new("app", "never_opened").unwrap();
        let submit = |retry: u8, ops: Vec<Mutation>| Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(db_id).bytes(),
            retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([retry.max(1); 16]).unwrap(),
            guards: vec![],
            ops,
            alternative: None,
            within: None,
        };
        let body = |submit: &Submit| {
            rtdb_adapter_api::typed::submit_to_wire(submit, db_id, "orders", None, None).unwrap()
        };
        async fn submitted(client: &mut DataClient<LocalGrpcChannel>, body: SubmitRequest) -> proto::Applied {
            let replies = client.submit(Request::new(futures::stream::once(std::future::ready(body)))).await.unwrap();
            let mut replies = replies.into_inner();
            let mut last = None;
            while let Some(reply) = replies.message().await.unwrap() {
                if !matches!(reply.outcome, Some(proto::submit_reply::Outcome::Decided(_))) {
                    last = reply.outcome;
                }
            }
            match last {
                Some(proto::submit_reply::Outcome::Applied(applied)) => applied,
                other => panic!("expected Applied, got {other:?}"),
            }
        }

        let definition = Mutation::Define(TableDef {
            table: grants_table.clone(),
            columns: vec![rtdb_typed::model::ColumnDef { name: "holder".into(), ty: rtdb_typed::model::ColumnType::Utf8, nullable: true, backfill: None }],
            indexes: vec![], valid_mode: false.into(), expires: false, place_by: None,
            domain: Some(rtdb_value::domain::DomainDecl {
                name: rtdb_value::domain::DomainName::new("grants").unwrap(), partition: None,
            }),
        });
        let put = Mutation::Put {
            table: grants_table.clone(),
            row: PutRow {
                id: b"g1".to_vec(), place: PLACE.to_vec(), units: Default::default(), valid_from: None, valid_to: None, expires: None,
                columns: BTreeMap::from([("holder".to_owned(), rtdb_typed::submit::Term::Value(rtdb_typed::model::Value::Utf8("alice".into())))]),
                bound_debits: Default::default(),
            },
        };
        let applied = submitted(&mut client, body(&submit(1, vec![definition, put]))).await;
        let expected_cut = applied.cut.clone().unwrap();

        // A query naming an unknown table fails with EpochMismatch (NOT UnknownTable) when epochs mismatch,
        // proving the epoch check short-circuits before query planning or table/section opening.
        let missing_query = Query {
            predicate: Predicate {
                table: missing_table,
                places: std::collections::BTreeSet::from([PLACE.to_vec()]),
                families: Default::default(),
                valid: rtdb_typed::filter::ValidSelect::All,
                filter: None,
            },
            shape: Shape::Count,
            staged: Default::default(),
            section_after: None,
        };
        let stale_wire = proto::EpochExpectation {
            catalog: Some(0),
            erasure: None,
            domains: vec![proto::DomainExpectation { domain: "grants".into(), bucket: None, epoch: Some(0) }],
        };
        let status = client.read(Request::new(proto::ReadRequest {
            database: "orders".into(),
            identity: Some(proto::read_request::Identity::DatabaseId(to_wire(db_id))),
            queries: vec![rtdb_adapter_api::typed::query_to_wire(&missing_query, None).unwrap()],
            expect_epochs: Some(stale_wire.clone()),
            report_work: true,
            ..Default::default()
        })).await.err().unwrap();
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        let refusal = crate::protocol::status::decode_status_refusal(&status).unwrap();
        let Some(proto::refusal::Reason::EpochMismatch(mismatch)) = refusal.reason else {
            panic!("expected EpochMismatch before table lookup, got {refusal:?}");
        };
        assert_eq!(mismatch.cut, Some(expected_cut.clone()));
        assert_eq!(
            rtdb_adapter_api::typed::epochs::epoch_mismatch_from_wire(&mismatch).unwrap().mismatch.changed,
            rtdb_value::epochs::EpochChange { catalog: true, erasure: false, domains: vec![0] },
        );
        let observed = mismatch.observed.unwrap();
        assert!(observed.catalog.unwrap() >= 1);
        assert!(observed.domains[0].epoch.unwrap() >= 1);

        // Direct HostedDatabase pre-scan check on a real table scan records zero query work on mismatch,
        // and executes the scan with observed epochs on match.
        let real_query = Query {
            predicate: Predicate {
                table: grants_table,
                places: std::collections::BTreeSet::from([PLACE.to_vec()]),
                families: Default::default(),
                valid: rtdb_typed::filter::ValidSelect::All,
                filter: None,
            },
            shape: Shape::PrimaryRows { project: Projection::All, limit: 10, after: None, include_system_from: false },
            staged: Default::default(),
            section_after: None,
        };
        let stale_typed = crate::protocol::epochs::expectation(Some(&stale_wire)).unwrap().unwrap();
        let mismatch_report = rtdb_typed::read::ReadReport::from(true);
        let outcome = direct.adapter_read_columnar_bounded(
            vec![real_query.clone()],
            None,
            rtdb_database::feeds::AdapterReadEvidence::None,
            &rtdb_value::scope::ScopeFilter::Unrestricted,
            &CancellationToken::new(),
            mismatch_report.clone(),
            None,
            Some(&stale_typed),
            true,
        ).await.unwrap();
        match outcome {
            CommittedReadOutcome::EpochMismatch { cut, mismatch, history_truncated, .. } => {
                assert_eq!(Some(cut.basis.position()), expected_cut.position);
                assert!(mismatch.changed.catalog);
                assert_eq!(mismatch.changed.domains, vec![0]);
                assert!(!history_truncated);
            }
            _ => panic!("expected pre-scan EpochMismatch"),
        }
        assert!(mismatch_report.evidence().cover.is_none(), "pre-scan mismatch must execute zero query scans");

        let fresh_wire = proto::EpochExpectation {
            catalog: observed.catalog,
            erasure: None,
            domains: vec![proto::DomainExpectation { domain: "grants".into(), bucket: None, epoch: observed.domains[0].epoch }],
        };
        let fresh_reply = client.read(Request::new(proto::ReadRequest {
            database: "orders".into(),
            identity: Some(proto::read_request::Identity::DatabaseId(to_wire(db_id))),
            queries: vec![rtdb_adapter_api::typed::query_to_wire(&real_query, None).unwrap()],
            expect_epochs: Some(fresh_wire),
            report_work: true,
            ..Default::default()
        })).await.unwrap().into_inner().message().await.unwrap().unwrap();
        let Some(proto::read_reply::Outcome::Page(page)) = fresh_reply.outcome else {
            panic!("expected ReadPage on matching epochs");
        };
        assert_eq!(page.cut, Some(expected_cut));
        assert_eq!(page.epochs.as_ref().map(|e| e.catalog), Some(observed.catalog));
        assert_eq!(page.work.len(), 1);
        drop(seat);
    }

    #[tokio::test]
    async fn a_non_transactional_read_holds_no_witness_and_flushed_warm_reads_zero_misses() {
        use std::{
            collections::BTreeMap,
            convert::Infallible,
            future::Future,
            net::SocketAddr,
            pin::Pin,
            task::{Context, Poll},
        };
        use rtdb_reclaim_ledger::held_answers::HeldAnswers;
        use rtdb_auth::{AuthConfig, Authenticator, Method, MethodRule, PolicyGrant, RightSet};
        use rtdb_cell::seat::Seat;
        use rtdb_cell_due::due_store::DueStore;
        use rtdb_database::{
            attached::{AttachmentGeneration, LocalAttachment, LocalCatalog},
            serving::{AttachmentAccess, HostedDatabase, ServingAttachment},
        };
        use rtdb_grpc::{admission::AdmissionLayer, origin::RequestOrigin, router::GrpcPathRouter};
        use rtdb_typed::{
            filter::{Column, Compare, Filter, Predicate, ValidSelect},
            model::{TableDef, TableName, Value as TV},
            query::{Projection, Query, Shape},
            submit::{Mutation, PutRow, Submit},
        };
        use rtdb_value::{coord::LogId, timestamp::Timestamp};
        use tokio_util::sync::CancellationToken;
        use tonic::body::Body;
        use tower::Service;
        use uuid::Uuid;
        use crate::cell::test_support::hosted_cell::HostedCell;

        struct OneAttachment {
            name: String,
            generation: Arc<AttachmentGeneration>,
            placed: HostedDatabase,
            cancellation: CancellationToken,
        }
        impl LocalAttachment for OneAttachment {
            fn name(&self) -> &str { &self.name }
            fn attachment_generation(&self) -> &Arc<AttachmentGeneration> { &self.generation }
            fn cancel(&self) { self.cancellation.cancel(); }
        }
        impl ServingAttachment for OneAttachment {
            fn placed(&self) -> &HostedDatabase { &self.placed }
        }

        #[derive(Clone)]
        struct LocalGrpcChannel {
            router: GrpcPathRouter,
        }
        impl Service<http::Request<Body>> for LocalGrpcChannel {
            type Response = http::Response<Body>;
            type Error = Infallible;
            type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

            fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                <GrpcPathRouter as Service<http::Request<Body>>>::poll_ready(&mut self.router, cx)
            }

            fn call(&mut self, mut req: http::Request<Body>) -> Self::Future {
                let mut origin = RequestOrigin::default();
                origin.remote = Some(SocketAddr::from(([127, 0, 0, 1], 9)));
                req.extensions_mut().insert(origin);
                req.headers_mut().insert("authorization", "Basic cnRkYjo=".parse().unwrap());
                self.router.call(req)
            }
        }

        let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
        let registers = DueStore::in_memory();
        let db_id = DatabaseId([45u8; 16]);
        let db_uuid = Uuid::from_bytes(db_id.0);
        cell.create(db_uuid).await;
        let logs = cell.logs().with_storage(cell.storage().reattached(|ports| {
            ports.row_deadline_store = Some(registers.deadlines().clone());
            ports.census_fence_reader = Some(Arc::new(registers.control_records()));
        }));
        let seat = Seat::new(logs.writer(db_uuid, 1).await.unwrap());
        let pool = seat.handle().files().engine_files().clone();
        let store = Arc::clone(pool.object_store());
        let placed = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory))
            .with_attachment_access(AttachmentAccess::Open);
        let direct = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory))
            .with_attachment_access(AttachmentAccess::Open);

        let catalog = Arc::new(LocalCatalog::<OneAttachment>::new());
        let generation = Arc::new(AttachmentGeneration { database: db_uuid.into(), writer_epoch: 1 });
        catalog
            .insert_open(Arc::new(OneAttachment {
                name: "itemsdb".into(),
                generation,
                placed,
                cancellation: CancellationToken::new(),
            }))
            .unwrap();

        let service = DataService::new(
            catalog,
            rtdb_effects::system::monotonic(),
            rtdb_effects::system::wall(),
            DataRoutes::Catalog,
            None,
            Duration::from_secs(300),
        );
        let authenticator = Authenticator::open(
            AuthConfig::UserList {
                users: BTreeMap::new(),
                rules: vec![MethodRule::any(Method::Trust)],
                grants: [(
                    "rtdb".to_owned(),
                    [("itemsdb".to_owned(), PolicyGrant::rights(RightSet::DATABASE_ALL))].into(),
                )]
                .into(),
            },
            Arc::clone(&cell.memory),
            rtdb_effects::system::monotonic(),
            None,
        )
        .await
        .unwrap();
        let admission = AdmissionLayer::new(
            authenticator,
            None,
            &cell.memory,
            rtdb_effects::system::monotonic(),
            rtdb_effects::system::wall(),
            CancellationToken::new(),
            16,
        );
        let mut router = GrpcPathRouter::new(rtdb_effects::system::monotonic());
        router.register_admitted(admission.admit(service));
        let mut client = DataClient::new(LocalGrpcChannel { router });

        const PLACE: &[u8] = b"p";
        let items_table = TableName::new("app", "items").unwrap();
        let submit = |retry: u8, ops: Vec<Mutation>| Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(db_id).bytes(),
            retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([retry.max(1); 16]).unwrap(),
            guards: vec![],
            ops,
            alternative: None,
            within: None,
        };
        let body = |submit: &Submit| {
            rtdb_adapter_api::typed::submit_to_wire(submit, db_id, "itemsdb", None, None).unwrap()
        };
        let definition = Mutation::Define(TableDef {
            table: items_table.clone(),
            columns: vec![rtdb_typed::model::ColumnDef { name: "holder".into(), ty: rtdb_typed::model::ColumnType::Utf8, nullable: true, backfill: None }],
            indexes: vec![], valid_mode: false.into(), expires: false, place_by: None, domain: None,
        });
        let ops = vec![
            definition,
            Mutation::Put {
                table: items_table.clone(),
                row: PutRow {
                    id: b"k1".to_vec(), place: PLACE.to_vec(), units: Default::default(), valid_from: None, valid_to: None, expires: None,
                    columns: BTreeMap::from([("holder".to_owned(), rtdb_typed::submit::Term::Value(TV::Utf8("alice".into())))]),
                    bound_debits: Default::default(),
                },
            },
            Mutation::Put {
                table: items_table.clone(),
                row: PutRow {
                    id: b"k2".to_vec(), place: PLACE.to_vec(), units: Default::default(), valid_from: None, valid_to: None, expires: None,
                    columns: BTreeMap::from([("holder".to_owned(), rtdb_typed::submit::Term::Value(TV::Utf8("bob".into())))]),
                    bound_debits: Default::default(),
                },
            },
        ];
        let mut replies = client.submit(Request::new(futures::stream::once(std::future::ready(body(&submit(1, ops)))))).await.unwrap().into_inner();
        let mut applied = None;
        while let Some(reply) = replies.message().await.unwrap() {
            if let Some(proto::submit_reply::Outcome::Applied(a)) = reply.outcome {
                applied = Some(a);
            }
        }
        assert!(applied.is_some());

        let point_query = Query {
            predicate: Predicate {
                table: items_table,
                places: std::collections::BTreeSet::from([PLACE.to_vec()]),
                families: Default::default(),
                valid: ValidSelect::All,
                filter: Some(Filter::Compare {
                    column: Column::Id,
                    op: Compare::Eq,
                    value: TV::Id(b"k2".to_vec()),
                }),
            },
            shape: Shape::PrimaryRows { project: Projection::All, limit: 1, after: None, include_system_from: false },
            staged: Default::default(),
            section_after: None,
        };
        let wire_query = rtdb_adapter_api::typed::query_to_wire(&point_query, None).unwrap();
        let held_prefix = HeldAnswers::prefix(db_uuid).unwrap().into_key();

        // 1. A non-transactional read (the default) returns exact rows with empty recorded_answer/answer_recipe and holds no witness.
        let omitted_reply = client.read(Request::new(proto::ReadRequest {
            database: "itemsdb".into(),
            identity: Some(proto::read_request::Identity::DatabaseId(to_wire(db_id))),
            queries: vec![wire_query.clone()],
            ..Default::default()
        })).await.unwrap().into_inner().message().await.unwrap().unwrap();
        let Some(proto::read_reply::Outcome::Page(omitted_page)) = omitted_reply.outcome else {
            panic!("expected ReadPage");
        };
        assert_eq!(omitted_page.answers.len(), 1);
        assert!(omitted_page.answers[0].recorded_answer.is_empty());
        assert!(omitted_page.answers[0].answer_recipe.is_empty());
        let held_after_omitted = store.list(Some(&held_prefix)).await.unwrap();
        assert!(held_after_omitted.is_empty(), "a non-transactional read must hold no witness");

        // 2. A transactional read (`record_answers: true`) returns identical rows AND holds its witness in ephemeral custody.
        let default_reply = client.read(Request::new(proto::ReadRequest {
            database: "itemsdb".into(),
            identity: Some(proto::read_request::Identity::DatabaseId(to_wire(db_id))),
            queries: vec![wire_query.clone()],
            record_answers: true,
            ..Default::default()
        })).await.unwrap().into_inner().message().await.unwrap().unwrap();
        let Some(proto::read_reply::Outcome::Page(default_page)) = default_reply.outcome else {
            panic!("expected ReadPage");
        };
        assert_eq!(default_page.answers.len(), 1);
        assert_eq!(omitted_page.answers[0].answer, default_page.answers[0].answer);
        assert!(!default_page.answers[0].recorded_answer.is_empty());
        assert!(!default_page.answers[0].answer_recipe.is_empty());
        let held_after_default = store.list(Some(&held_prefix)).await.unwrap();
        assert_eq!(held_after_default.len(), 1);

        // An unwitnessed read at a named position returns the same rows, holds nothing and carries the seal only when asked.
        let named = proto::ReadRequest {
            database: "itemsdb".into(),
            identity: Some(proto::read_request::Identity::DatabaseId(to_wire(db_id))),
            selector: Some(proto::read_request::Selector::At(default_page.cut.as_ref().unwrap().position.unwrap())),
            queries: vec![wire_query.clone()],
            ..Default::default()
        };
        for (request, sealed) in [
            (named.clone(), true),
            (proto::ReadRequest { unwitnessed: true, ..named.clone() }, false),
            (proto::ReadRequest { unwitnessed: true, require_cut_evidence: true, ..named }, true),
        ] {
            let reply = client.read(Request::new(request)).await.unwrap().into_inner().message().await.unwrap().unwrap();
            let Some(proto::read_reply::Outcome::Page(page)) = reply.outcome else {
                panic!("expected ReadPage");
            };
            let rows = |page: &proto::ReadPage| match &page.answers[0].answer {
                Some(proto::answer::Answer::Rows(rows)) => rows.arrow_ipc.clone(),
                other => panic!("expected rows, received {other:?}"),
            };
            assert_eq!(rows(&page), rows(&default_page));
            assert_eq!(page.evidence.is_some(), sealed);
            assert!(page.answers[0].recorded_answer.is_empty());
        }
        assert_eq!(store.list(Some(&held_prefix)).await.unwrap().len(), 1);

        // 3. Flush both sys.definitions and app.items, warm once, then verify warm reads do ZERO BufferPool misses and ZERO new held witnesses.
        assert!(direct.health().finish_block().await.unwrap());
        let warm_seed = client.read(Request::new(proto::ReadRequest {
            database: "itemsdb".into(),
            identity: Some(proto::read_request::Identity::DatabaseId(to_wire(db_id))),
            queries: vec![wire_query.clone()],
            ..Default::default()
        })).await.unwrap().into_inner().message().await.unwrap().unwrap();
        let Some(proto::read_reply::Outcome::Page(seed_page)) = warm_seed.outcome else {
            panic!("expected ReadPage after flush");
        };
        assert_eq!(seed_page.answers[0].answer, default_page.answers[0].answer);
        assert!(seed_page.answers[0].recorded_answer.is_empty());

        let misses_after_warm = pool.budget().misses();
        let decodes_after_warm = pool.budget().page_decodes();
        for _ in 0..3 {
            let reply = client.read(Request::new(proto::ReadRequest {
                database: "itemsdb".into(),
                identity: Some(proto::read_request::Identity::DatabaseId(to_wire(db_id))),
                queries: vec![wire_query.clone()],
                ..Default::default()
            })).await.unwrap().into_inner().message().await.unwrap().unwrap();
            let Some(proto::read_reply::Outcome::Page(page)) = reply.outcome else {
                panic!("expected warm ReadPage");
            };
            assert_eq!(page.answers[0].answer, default_page.answers[0].answer);
            assert!(page.answers[0].recorded_answer.is_empty());
            assert!(page.answers[0].answer_recipe.is_empty());
        }
        assert_eq!(pool.budget().misses(), misses_after_warm, "warm post-flush reads must incur zero BufferPool misses");
        assert_eq!(pool.budget().page_decodes(), decodes_after_warm, "warm post-flush reads must incur zero page decodes");
        assert_eq!(store.list(Some(&held_prefix)).await.unwrap().len(), 1);
        drop(seat);
    }

    #[test]
    fn capabilities_publish_plan_join_order() {
        assert_eq!(DataService::route(data_paths::PLAN_JOIN_ORDER), Some(Route::Read));
        assert!(verbs::data_features()
            .iter()
            .any(|name| name == rtdb_adapter_api::typed::planning::PLAN_JOIN_ORDER_FEATURE));
    }

    #[test]
    fn peer_plan_read_index_enforces_selector_database_and_no_signed_cut() {
        use rtdb_adapter_api::typed::planning::plan_join_order_request_to_wire;
        use rtdb_typed::{
            algebra::{ScopeAdmission, ValidTime as AlgebraValidTime},
            model::TableName,
            planning::{IndexShape, JoinOrderPlanRequest, JoinOrderStepSpec, JoinOrderTarget},
            query::equijoin::Mode,
        };

        let db = DatabaseId([2; 16]);
        let other = DatabaseId([3; 16]);
        let req = JoinOrderPlanRequest {
            base_table: Some(TableName::new("app", "orders").unwrap()),
            base_admission: ScopeAdmission::PUBLIC,
            base_valid_time: AlgebraValidTime::Atemporal,
            base_staged: false,
            protected_order_fixed: false,
            allow_cost_alternatives: true,
            steps: vec![JoinOrderStepSpec {
                parents: vec![0],
                must_precede_by: Vec::new(),
                commutes: true,
                mode: Mode::Inner,
                unique: true,
                right_admission: ScopeAdmission::PUBLIC,
                right_valid_time: AlgebraValidTime::Atemporal,
                staged: false,
                base_key_column: Some("_id".into()),
                target: JoinOrderTarget::Table {
                    table: TableName::new("app", "small").unwrap(),
                    index: "_id".into(),
                    key_columns: vec!["_id".into()],
                    index_shape: IndexShape::UniqueExactKey,
                    filter_column: None,
                    has_residual_filter: false,
                },
            }],
        };
        let wire = |database_id: DatabaseId, epoch: Option<u64>, selector: PlanSelector| {
            let body = plan_join_order_request_to_wire(
                "orders".into(),
                to_wire(database_id),
                epoch,
                selector,
                0,
                &req,
            )
            .unwrap();
            DecodedPlanJoinOrder::try_from(&body).unwrap()
        };

        let basis = Cut::new(db.0, 42);
        let value = tonic::metadata::MetadataValue::from_bytes(&basis.to_bytes());
        let mut metadata = MetadataMap::new();
        assert_eq!(peer_plan_read_index(false, &metadata, &wire(db, None, PlanSelector::Head)).unwrap(), None);

        metadata.insert_bin(READ_INDEX_HEADER, value.clone());
        assert!(peer_plan_read_index(false, &metadata, &wire(db, None, PlanSelector::Head)).is_err());
        assert_eq!(
            peer_plan_read_index(true, &metadata, &wire(db, None, PlanSelector::Head)).unwrap(),
            Some(CertifiedCut { basis, signed_cut: None })
        );
        assert!(peer_plan_read_index(true, &metadata, &wire(other, None, PlanSelector::Head)).is_err());
        assert!(peer_plan_read_index(true, &metadata, &wire(db, None, PlanSelector::Exact(40))).is_err());
        assert!(peer_plan_read_index(true, &metadata, &wire(db, Some(7), PlanSelector::Exact(43))).is_err());
        assert_eq!(
            peer_plan_read_index(true, &metadata, &wire(db, Some(7), PlanSelector::Exact(40)))
                .unwrap()
                .unwrap()
                .basis,
            Cut::new(db.0, 40)
        );
        assert!(peer_plan_read_index(true, &metadata, &wire(db, Some(7), PlanSelector::AtLeast(40))).is_err());

        metadata.insert_bin(
            READ_INDEX_SIGNED_CUT_HEADER,
            tonic::metadata::MetadataValue::from_bytes(&proto::SignedCut::default().encode_to_vec()),
        );
        assert!(peer_plan_read_index(true, &metadata, &wire(db, None, PlanSelector::Head)).is_err());
    }

    #[tokio::test]
    async fn plan_join_order_rpc_serves_costed_skews_respects_disclosure_history_erasure_and_refuses_invalid() {
        use std::{
            collections::{BTreeMap, BTreeSet},
            convert::Infallible,
            future::Future,
            net::SocketAddr,
            pin::Pin,
            task::{Context, Poll},
        };
        use rtdb_adapter_api::typed::planning::{
            PLAN_JOIN_ORDER_FEATURE, PLAN_JOIN_ORDER_MAX_BYTES, plan_join_order_answer_from_wire,
            plan_join_order_request_to_wire,
        };
        use rtdb_auth::{AuthConfig, Authenticator, Method, MethodRule, PolicyGrant, Right, RightSet};
        use rtdb_cell::seat::Seat;
        use rtdb_cell_due::due_store::DueStore;
        use rtdb_database::{
            attached::{AttachmentGeneration, LocalAttachment, LocalCatalog},
            serving::{AttachmentAccess, HostedDatabase, ServingAttachment},
        };
        use rtdb_grpc::{admission::AdmissionLayer, origin::RequestOrigin, router::GrpcPathRouter};
        use rtdb_typed::{
            algebra::{ScopeAdmission, ValidTime as AlgebraValidTime},
            model::{TableDef, TableName},
            planning::{
                IndexShape, JoinOrderPlanRequest, JoinOrderStepSpec, JoinOrderTarget,
                PhysicalStrategy, RejectedCandidate, RejectionReason, SelectionBasis,
            },
            query::equijoin::Mode,
            submit::{EraseUnits, Mutation, PutRow, Submit},
        };
        use rtdb_value::{coord::LogId, scope::ScopeTagColumn, timestamp::Timestamp};
        use tokio_util::sync::CancellationToken;
        use tonic::body::Body;
        use tower::Service;
        use uuid::Uuid;
        use crate::cell::test_support::hosted_cell::HostedCell;

        struct OneAttachment {
            name: String,
            generation: Arc<AttachmentGeneration>,
            placed: HostedDatabase,
            cancellation: CancellationToken,
        }
        impl LocalAttachment for OneAttachment {
            fn name(&self) -> &str { &self.name }
            fn attachment_generation(&self) -> &Arc<AttachmentGeneration> { &self.generation }
            fn cancel(&self) { self.cancellation.cancel(); }
        }
        impl ServingAttachment for OneAttachment {
            fn placed(&self) -> &HostedDatabase { &self.placed }
        }

        #[derive(Clone)]
        struct AuthGrpcChannel {
            router: GrpcPathRouter,
            auth: &'static str,
        }
        impl Service<http::Request<Body>> for AuthGrpcChannel {
            type Response = http::Response<Body>;
            type Error = Infallible;
            type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

            fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                <GrpcPathRouter as Service<http::Request<Body>>>::poll_ready(&mut self.router, cx)
            }

            fn call(&mut self, mut req: http::Request<Body>) -> Self::Future {
                let mut origin = RequestOrigin::default();
                origin.remote = Some(SocketAddr::from(([127, 0, 0, 1], 9)));
                req.extensions_mut().insert(origin);
                req.headers_mut().insert("authorization", self.auth.parse().unwrap());
                self.router.call(req)
            }
        }

        let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
        let registers = DueStore::in_memory();
        let db_id = DatabaseId([43u8; 16]);
        let db_uuid = Uuid::from_bytes(db_id.0);
        cell.create(db_uuid).await;
        let logs = cell.logs().with_storage(cell.storage().reattached(|ports| {
            ports.row_deadline_store = Some(registers.deadlines().clone());
            ports.census_fence_reader = Some(Arc::new(registers.control_records()));
        }));
        let seat = Seat::new(logs.writer(db_uuid, 1).await.unwrap());
        let placed = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory))
            .with_attachment_access(AttachmentAccess::Open);

        let catalog = Arc::new(LocalCatalog::<OneAttachment>::new());
        let generation = Arc::new(AttachmentGeneration { database: db_uuid.into(), writer_epoch: 1 });
        catalog
            .insert_open(Arc::new(OneAttachment {
                name: "orders".into(),
                generation,
                placed,
                cancellation: CancellationToken::new(),
            }))
            .unwrap();

        let service = DataService::new(
            catalog,
            rtdb_effects::system::monotonic(),
            rtdb_effects::system::wall(),
            DataRoutes::Catalog,
            None,
            Duration::from_secs(300),
        );
        let authenticator = Authenticator::open(
            AuthConfig::UserList {
                users: BTreeMap::new(),
                rules: vec![MethodRule::any(Method::Trust)],
                grants: [
                    (
                        "rtdb".to_owned(),
                        [("orders".to_owned(), PolicyGrant::rights(RightSet::DATABASE_ALL.with(Right::Erase)))].into(),
                    ),
                    (
                        "public".to_owned(),
                        [("orders".to_owned(), PolicyGrant::rights(RightSet::only(Right::Read)))].into(),
                    ),
                ]
                .into(),
            },
            Arc::clone(&cell.memory),
            rtdb_effects::system::monotonic(),
            None,
        )
        .await
        .unwrap();
        let admission = AdmissionLayer::new(
            authenticator,
            None,
            &cell.memory,
            rtdb_effects::system::monotonic(),
            rtdb_effects::system::wall(),
            CancellationToken::new(),
            16,
        );
        let mut router = GrpcPathRouter::new(rtdb_effects::system::monotonic());
        router.register_admitted(admission.admit(service));
        let mut client = DataClient::new(AuthGrpcChannel { router: router.clone(), auth: "Basic cnRkYjo=" });
        let mut public_client = DataClient::new(AuthGrpcChannel { router, auth: "Basic cHVibGljOg==" });

        let t_orders = TableName::new("app", "orders").unwrap();
        let t_big = TableName::new("app", "big").unwrap();
        let t_small = TableName::new("app", "small").unwrap();
        let t_gov = TableName::new("app", "gov").unwrap();
        let def_of = |table: &TableName| TableDef {
            table: table.clone(),
            columns: vec![],
            indexes: vec![],
            valid_mode: false.into(),
            expires: false,
            place_by: None,
            domain: None,
        };
        let put = |table: &TableName, id: &str, units: BTreeSet<Vec<u8>>| Mutation::Put {
            table: table.clone(),
            row: PutRow {
                id: id.as_bytes().to_vec(),
                place: b"p".to_vec(),
                units,
                valid_from: None,
                valid_to: None,
                expires: None,
                columns: BTreeMap::new(),
                bound_debits: Default::default(),
            },
        };
        async fn apply(client: &mut DataClient<AuthGrpcChannel>, db_id: DatabaseId, retry: u8, ops: Vec<Mutation>) -> u64 {
            let typed = Submit {
                fence_lineage: None, blinding: None,
                database_id: LogId::of(db_id).bytes(),
                retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([retry; 16]).unwrap(),
                guards: vec![],
                ops,
                alternative: None,
                within: None,
            };
            let body = rtdb_adapter_api::typed::submit_to_wire(
                &typed,
                db_id,
                "orders",
                None,
                None,
            )
            .unwrap();
            let mut stream = client
                .submit(Request::new(futures::stream::once(std::future::ready(body))))
                .await
                .unwrap()
                .into_inner();
            let mut applied_cut = None;
            while let Some(reply) = stream.message().await.unwrap() {
                if let Some(proto::submit_reply::Outcome::Applied(applied)) = reply.outcome {
                    applied_cut = Some(applied.cut.unwrap().position.unwrap());
                }
            }
            applied_cut.expect("submit should apply")
        }

        let mut unit = rtdb_value::key_id::HOME_UNIT_PREFIX.to_be_bytes().to_vec();
        unit.extend_from_slice(b"erased-subject-unit");
        let mut init_ops = vec![
            Mutation::Define(def_of(&t_orders)),
            Mutation::Define(def_of(&t_big)),
            Mutation::Define(def_of(&t_small)),
            Mutation::DefineGoverned {
                def: def_of(&t_gov),
                visibility: ScopeTagColumn { column: rtdb_typed::model::PLACE.into() },
            },
        ];
        for i in 0..40u32 {
            init_ops.push(put(&t_orders, &format!("o{i}"), BTreeSet::new()));
            init_ops.push(put(&t_big, &format!("b{i}"), BTreeSet::new()));
        }
        init_ops.push(put(&t_small, "s0", BTreeSet::from([unit.clone()])));
        init_ops.push(put(&t_gov, "g0", BTreeSet::new()));
        let cut1 = apply(&mut client, db_id, 1, init_ops).await;

        let step = |right: &TableName, parents: Vec<usize>| JoinOrderStepSpec {
            parents,
            must_precede_by: Vec::new(),
            commutes: true,
            mode: Mode::Inner,
            unique: true,
            right_admission: ScopeAdmission::PUBLIC,
            right_valid_time: AlgebraValidTime::Atemporal,
            staged: false,
            base_key_column: Some("_id".into()),
            target: JoinOrderTarget::Table {
                table: right.clone(),
                index: "_id".into(),
                key_columns: vec!["_id".into()],
                index_shape: IndexShape::UniqueExactKey,
                filter_column: None,
                has_residual_filter: false,
            },
        };
        let req = JoinOrderPlanRequest {
            base_table: Some(t_orders.clone()),
            base_admission: ScopeAdmission::PUBLIC,
            base_valid_time: AlgebraValidTime::Atemporal,
            base_staged: false,
            protected_order_fixed: false,
            allow_cost_alternatives: true,
            steps: vec![step(&t_big, vec![0]), step(&t_small, vec![0])],
        };

        // 1. Opposite skews at Head pick `[1, 0]` then `[0, 1]` when reversed.
        let mut wire_req = Request::new(
            plan_join_order_request_to_wire("orders".into(), to_wire(db_id), None, PlanSelector::Head, 0, &req).unwrap(),
        );
        wire_req.metadata_mut().insert(REQUIRE_HEADER, PLAN_JOIN_ORDER_FEATURE.parse().unwrap());
        let reply = client.plan_join_order(wire_req).await.unwrap().into_inner();
        let Some(proto::plan_join_order_reply::Outcome::Plan(answer)) = reply.outcome else {
            panic!("expected plan answer");
        };
        let decoded = plan_join_order_answer_from_wire(&req, &answer).unwrap();
        assert_eq!(decoded.cut.position, Some(cut1));
        assert_eq!(decoded.choice.plan, vec![1, 0]);
        assert_eq!(decoded.choice.receipt.chosen, PhysicalStrategy::JoinOrderCosted);
        assert_eq!(decoded.choice.receipt.basis, SelectionBasis::CostEstimated);

        let flipped_req = JoinOrderPlanRequest {
            steps: vec![step(&t_small, vec![0]), step(&t_big, vec![0])],
            ..req.clone()
        };
        let reply = client
            .plan_join_order(Request::new(
                plan_join_order_request_to_wire("orders".into(), to_wire(db_id), None, PlanSelector::AtLeast(cut1), 1000, &flipped_req)
                    .unwrap(),
            ))
            .await
            .unwrap()
            .into_inner();
        let Some(proto::plan_join_order_reply::Outcome::Plan(answer)) = reply.outcome else {
            panic!("expected plan answer for AtLeast");
        };
        let decoded = plan_join_order_answer_from_wire(&flipped_req, &answer).unwrap();
        assert!(decoded.cut.position >= Some(cut1));
        assert_eq!(decoded.choice.plan, vec![0, 1]);
        assert_eq!(decoded.choice.receipt.chosen, PhysicalStrategy::JoinOrderCosted);

        // 2. Dependent join preserves parent order `[0, 1]` despite skew.
        let dep_req = JoinOrderPlanRequest {
            steps: vec![step(&t_big, vec![0]), step(&t_small, vec![1])],
            ..req.clone()
        };
        let reply = client
            .plan_join_order(Request::new(
                plan_join_order_request_to_wire("orders".into(), to_wire(db_id), None, PlanSelector::Head, 0, &dep_req)
                    .unwrap(),
            ))
            .await
            .unwrap()
            .into_inner();
        let Some(proto::plan_join_order_reply::Outcome::Plan(answer)) = reply.outcome else {
            panic!("expected plan answer for dependent join");
        };
        let decoded = plan_join_order_answer_from_wire(&dep_req, &answer).unwrap();
        assert_eq!(decoded.choice.plan, vec![0, 1]);

        // 3. Advance head with an erasure of `unit`; historical cut fails closed with StatisticsStale,
        //    governed right table at historical cut preserves DisallowedByScope precedence (F07-02),
        //    and erased head fails closed on active erasure mask.
        cell.pass_writes();
        let cut2 = apply(
            &mut client,
            db_id,
            2,
            vec![Mutation::Erase(EraseUnits {
                units: BTreeSet::from([unit]),
                permit: [7; 32],
                hold: None,
                requested_at: None,
            })],
        )
        .await;
        assert!(cut2 > cut1);

        let hist_reply = client
            .plan_join_order(Request::new(
                plan_join_order_request_to_wire("orders".into(), to_wire(db_id), None, PlanSelector::Exact(cut1), 0, &req)
                    .unwrap(),
            ))
            .await
            .unwrap()
            .into_inner();
        let Some(proto::plan_join_order_reply::Outcome::Plan(hist_answer)) = hist_reply.outcome else {
            panic!("expected historical plan answer");
        };
        let hist = plan_join_order_answer_from_wire(&req, &hist_answer).unwrap();
        assert_eq!(hist.cut.position, Some(cut1));
        assert_eq!(hist.choice.plan, vec![0, 1]);
        assert_eq!(hist.choice.receipt.chosen, PhysicalStrategy::JoinOrderStatic);
        assert!(hist.choice.receipt.rejected.contains(&RejectedCandidate {
            strategy: PhysicalStrategy::JoinOrderCosted,
            reason: RejectionReason::StatisticsStale,
        }));

        let gov_req = JoinOrderPlanRequest {
            steps: vec![step(&t_big, vec![0]), step(&t_gov, vec![0])],
            ..req.clone()
        };
        let gov_hist_reply = client
            .plan_join_order(Request::new(
                plan_join_order_request_to_wire("orders".into(), to_wire(db_id), None, PlanSelector::Exact(cut1), 0, &gov_req)
                    .unwrap(),
            ))
            .await
            .unwrap()
            .into_inner();
        let Some(proto::plan_join_order_reply::Outcome::Plan(gov_answer)) = gov_hist_reply.outcome else {
            panic!("expected governed historical plan answer");
        };
        let gov_hist = plan_join_order_answer_from_wire(&gov_req, &gov_answer).unwrap();
        assert_eq!(gov_hist.choice.plan, vec![0, 1]);
        assert!(gov_hist.choice.receipt.rejected.contains(&RejectedCandidate {
            strategy: PhysicalStrategy::JoinOrderCosted,
            reason: RejectionReason::DisallowedByScope,
        }));

        let erased_reply = client
            .plan_join_order(Request::new(
                plan_join_order_request_to_wire("orders".into(), to_wire(db_id), None, PlanSelector::Head, 0, &req)
                    .unwrap(),
            ))
            .await
            .unwrap()
            .into_inner();
        let Some(proto::plan_join_order_reply::Outcome::Plan(erased_answer)) = erased_reply.outcome else {
            panic!("expected erased head plan answer");
        };
        let erased = plan_join_order_answer_from_wire(&req, &erased_answer).unwrap();
        assert_eq!(erased.cut.position, Some(cut2));
        assert_eq!(erased.choice.plan, vec![0, 1]);
        assert_eq!(erased.choice.receipt.chosen, PhysicalStrategy::JoinOrderStatic);

        // 4. Wrong database_id returns Outcome::Refusal(Gone / Rebound), never static fallback.
        let wrong_db = DatabaseId([99u8; 16]);
        let rebound_reply = client
            .plan_join_order(Request::new(
                plan_join_order_request_to_wire("orders".into(), to_wire(wrong_db), None, PlanSelector::Head, 0, &req)
                    .unwrap(),
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(matches!(
            rebound_reply.outcome,
            Some(proto::plan_join_order_reply::Outcome::Refusal(proto::Refusal {
                reason: Some(Reason::Gone(proto::refusal::Gone { cause, .. })),
                ..
            })) if cause == proto::refusal::GoneCause::Rebound as i32
        ));

        // 5. Restricted principal (PublicOnly) is refused ROW_VISIBILITY before planning.
        let restricted_err = public_client
            .plan_join_order(Request::new(
                plan_join_order_request_to_wire("orders".into(), to_wire(db_id), None, PlanSelector::Head, 0, &req)
                    .unwrap(),
            ))
            .await
            .unwrap_err();
        let restricted_refusal = rtdb_adapter_api::status::decode_refusal(&restricted_err).unwrap().unwrap();
        assert!(matches!(
            restricted_refusal.reason,
            Some(Reason::Unsupported(ref u)) if u.feature == rtdb_principal::ROW_VISIBILITY
        ));

        // 6. Unknown enum and oversized 64 KiB receive frame are refused cleanly.
        let mut bad_enum = plan_join_order_request_to_wire("orders".into(), to_wire(db_id), None, PlanSelector::Head, 0, &req).unwrap();
        bad_enum.base_valid_time = 99;
        let enum_err = client.plan_join_order(Request::new(bad_enum)).await.unwrap_err();
        assert_eq!(enum_err.code(), tonic::Code::InvalidArgument);

        let oversized = proto::PlanJoinOrderRequest {
            database: "x".repeat(PLAN_JOIN_ORDER_MAX_BYTES + 1),
            database_id: to_wire(db_id),
            ..Default::default()
        };
        let size_err = client.plan_join_order(Request::new(oversized)).await.unwrap_err();
        let size_refusal = rtdb_adapter_api::status::decode_refusal(&size_err).unwrap().unwrap();
        assert!(matches!(
            size_refusal.reason,
            Some(Reason::LimitExceeded(proto::refusal::LimitExceeded { kind, .. }))
                if kind == proto::refusal::LimitKind::ReadRequestBytes as i32
        ));

        drop(seat);
    }

    #[test]
    fn traffic_lane_metadata_defaults_to_interactive_and_rejects_invalid_or_duplicate() {
        let mut metadata = MetadataMap::new();
        assert_eq!(parse_traffic_lane(&metadata).unwrap(), TrafficLane::Interactive);

        for (raw, expected) in [
            ("interactive", TrafficLane::Interactive),
            ("bulk", TrafficLane::Bulk),
            ("background", TrafficLane::Background),
            ("BULK", TrafficLane::Bulk),
        ] {
            metadata.insert(TRAFFIC_LANE_HEADER, raw.parse().unwrap());
            assert_eq!(parse_traffic_lane(&metadata).unwrap(), expected);
        }

        metadata.insert(TRAFFIC_LANE_HEADER, "urgent".parse().unwrap());
        let invalid = parse_traffic_lane(&metadata).unwrap_err();
        assert_eq!(invalid.code(), tonic::Code::InvalidArgument);
        let refusal = crate::protocol::status::decode_status_refusal(&invalid).unwrap();
        assert!(matches!(refusal.reason, Some(Reason::InvalidRequest(_))));

        metadata.insert(TRAFFIC_LANE_HEADER, "interactive".parse().unwrap());
        metadata.append(TRAFFIC_LANE_HEADER, "bulk".parse().unwrap());
        let dup = parse_traffic_lane(&metadata).unwrap_err();
        assert_eq!(dup.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn relayed_request_forwards_traffic_lane_and_tightens_remaining_grpc_timeout() {
        let monotonic = rtdb_effects::system::monotonic();
        let mut metadata = MetadataMap::new();
        metadata.insert(TRAFFIC_LANE_HEADER, "bulk".parse().unwrap());
        let deadline = monotonic.now().saturating_add(Duration::from_secs(2));
        let forwarded = relayed_with_deadline(&metadata, (), monotonic.as_ref(), Some(deadline), RefusalEffect::NotApplied).unwrap();
        assert_eq!(forwarded.metadata().get(TRAFFIC_LANE_HEADER).unwrap(), "bulk");
        assert!(forwarded.metadata().contains_key(GRPC_TIMEOUT_HEADER));

        let expired = monotonic.now();
        let err = relayed_with_deadline(&metadata, (), monotonic.as_ref(), Some(expired), RefusalEffect::NotApplied).unwrap_err();
        assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
    }

    #[tokio::test]
    async fn read_streams_release_independent_admissions_over_one_backing() {
        let gate = LaneConcurrencyGate::with_total(2);
        let memory = MemoryBudget::new(2048);
        let backing = memory.reserve(512).unwrap();
        let weak = Arc::downgrade(&backing);
        let open = || {
            let controls = RequestControls {
                lane: TrafficLane::Interactive, deadline: None,
                _scan_permit: Some(gate.try_acquire(TrafficLane::Interactive).unwrap()),
            };
            let charged = memory.reserve_with_backing(512, [Arc::clone(&backing)].into_iter()).unwrap();
            let replies = futures::stream::iter([Ok(proto::ReadReply::default())]).boxed();
            DataService::read_replies(replies, controls, charged, ReadReport::default(), false)
        };
        let cancelled = open();
        let mut stalled = open();
        drop(backing);
        assert!(gate.try_acquire(TrafficLane::Interactive).is_err());
        assert!(memory.try_reserve(512).is_none());
        drop(cancelled);
        assert_eq!(gate.snapshot().active_total(), 1);
        assert!(stalled.next().await.unwrap().is_ok());
        assert!(weak.upgrade().is_some());
        assert_eq!(memory.used_bytes(), 1024 + std::mem::size_of::<Arc<MemoryReservation>>());
        assert!(gate.try_acquire(TrafficLane::Interactive).is_ok());
        assert!(stalled.next().await.is_none());
        assert_eq!(gate.snapshot().active_total(), 0);
        assert!(weak.upgrade().is_none());
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn cancelling_after_a_page_releases_the_request_before_the_next_poll() {
        let gate = LaneConcurrencyGate::with_total(1);
        let memory = MemoryBudget::new(544);
        let controls = RequestControls {
            lane: TrafficLane::Interactive, deadline: None,
            _scan_permit: Some(gate.try_acquire(TrafficLane::Interactive).unwrap()),
        };
        let replies = futures::stream::iter([Ok(proto::ReadReply::default())]).chain(futures::stream::pending()).boxed();
        let mut stream = DataService::read_replies(replies, controls, charge(&memory, 32, 1).unwrap(), ReadReport::default(), false);
        assert!(stream.next().await.unwrap().is_ok());
        assert!(gate.try_acquire(TrafficLane::Interactive).is_err());
        assert!(charge(&memory, 32, 1).is_err());
        drop(stream);
        assert_eq!(gate.snapshot().active_total(), 0);
        assert_eq!(memory.used_bytes(), 0);
    }

    struct NoDatabases;
    impl ServingCatalog for NoDatabases {
        fn serving(&self, _name: &str) -> rtdb_value::error::Result<Arc<dyn ServingAttachment>> {
            Err(Anomaly::gone("empty"))
        }
        fn serving_database(&self, _database: [u8; 16]) -> Option<Arc<dyn ServingAttachment>> {
            None
        }
        fn require_current(&self, _attachment: &Arc<dyn ServingAttachment>) -> rtdb_value::error::Result<()> {
            Ok(())
        }
    }

    /// The admission of a local root caller, as the admission layer grants it.
    async fn admitted_root() -> Admitted { admitted_for(None).await }

    /// The same admission, for a call that names `timeout`.
    async fn admitted_for(timeout: Option<&str>) -> Admitted { admitted_under(timeout, None).await }

    /// A call whose caller states `timeout`, at a node that gives it `read_time`.
    async fn admitted_under(timeout: Option<&str>, read_time: Option<Duration>) -> Admitted {
        use rtdb_auth::{AuthConfig, Authenticator};
        use rtdb_crypto::ConnectionProof;
        use rtdb_grpc::{admission::{AdmissionLayer, Route}, origin::RequestOrigin};
        use tokio_util::sync::CancellationToken;

        let memory = MemoryBudget::new(1 << 20);
        let monotonic = rtdb_effects::system::monotonic();
        let wall = rtdb_effects::system::wall();
        let auth = Authenticator::open(AuthConfig::InsecureLocalRoot, Arc::clone(&memory), Arc::clone(&monotonic), None).await.unwrap();
        let layer = AdmissionLayer::new(auth, None, &memory, Arc::clone(&monotonic), wall, CancellationToken::new(), 4);
        let mut req = http::Request::builder().uri("/rtdb.data.v1.Data/Read").body(Body::empty()).unwrap();
        req.headers_mut().insert("authorization", "Basic cnRkYjo=".parse().unwrap());
        if let Some(timeout) = timeout {
            req.headers_mut().insert(GRPC_TIMEOUT_HEADER, timeout.parse().unwrap());
        }
        req.extensions_mut().insert(RequestOrigin {
            remote: Some(std::net::SocketAddr::from(([127, 0, 0, 1], 9))),
            proof: ConnectionProof::Anonymous,
            listener: rtdb_auth::ListenerAuth::Plain,
            ..Default::default()
        });

        #[derive(Clone)]
        struct CaptureAdmitted(Arc<Mutex<Option<Admitted>>>, Option<Duration>);
        impl NamedService for CaptureAdmitted { const NAME: &'static str = data_paths::SERVICE; }
        impl AdmittedRoutes for CaptureAdmitted {
            fn route(_path: &str) -> Option<Route> { Some(Route::Read) }
            fn write_state(path: &str) -> WriteState { write_of(path) }
            fn statement_time(&self, _: &str) -> Option<Duration> { self.1 }
        }
        impl tower::Service<http::Request<Body>> for CaptureAdmitted {
            type Response = http::Response<Body>;
            type Error = std::convert::Infallible;
            type Future = std::pin::Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;
            fn poll_ready(&mut self, _: &mut std::task::Context<'_>) -> std::task::Poll<Result<(), Self::Error>> {
                std::task::Poll::Ready(Ok(()))
            }
            fn call(&mut self, request: http::Request<Body>) -> Self::Future {
                *self.0.lock().unwrap() = request.extensions().get::<Admitted>().cloned();
                Box::pin(async { Ok(http::Response::new(Body::empty())) })
            }
        }

        let slot = Arc::new(Mutex::new(None));
        let mut svc = layer.admit(CaptureAdmitted(Arc::clone(&slot), read_time));
        let _ = svc.call(req).await.unwrap();
        slot.lock().unwrap().take().unwrap()
    }

    #[tokio::test]
    async fn a_read_without_a_deadline_ends_at_the_read_time_of_the_node_and_says_so() {
        let clock = rtdb_effects::system::monotonic();
        let node = Some(Duration::from_millis(50));
        for (timeout, read_time, ended) in [
            (None, node, read_time_status(RefusalEffect::NotApplied)),
            (Some("1H"), node, read_time_status(RefusalEffect::NotApplied)),
            (Some("50m"), Some(Duration::from_secs(300)), deadline_exceeded_status(RefusalEffect::NotApplied)),
        ] {
            let admitted = admitted_under(timeout, read_time).await;
            let status = run_until(&admitted, clock.as_ref(), admitted.deadline(), std::future::pending::<()>(), RefusalEffect::NotApplied).await.unwrap_err();
            assert_eq!((status.code(), status.message()), (ended.code(), ended.message()), "{timeout:?}");
        }
        let outer = <DataService as AdmittedRoutes>::stopped(Stop::StatementTime, WriteState::Reads);
        assert_eq!(outer.message(), read_time_status(RefusalEffect::NotApplied).message());
    }

    #[tokio::test]
    async fn data_service_scan_admission_preserves_interactive_headroom_and_fast_rejects_expired_deadlines() {
        use rtdb_database::serving::ServingCatalog;
        use rtdb_value::error::Overload;


        let monotonic = rtdb_effects::system::monotonic();
        let wall = rtdb_effects::system::wall();
        let service = DataService::with_scan_admission(
            Arc::new(NoDatabases),
            monotonic,
            wall,
            DataRoutes::Catalog,
            None,
            LaneConcurrencyGate::new(LaneConcurrencyLimits::new(4, 2, 2, 1)),
            Duration::from_secs(300),
        );
        for path in [data_paths::READ, data_paths::PLAN_JOIN_ORDER, data_paths::SEALED_READ] {
            assert_eq!(service.statement_time(path), Some(Duration::from_secs(300)), "{path}");
        }
        for path in [data_paths::CHANGES, data_paths::SEALED_CHANGES, data_paths::SUBSCRIBE_GLOBAL_CHANGES, data_paths::WATCH_INDEX_COVERAGE, data_paths::SUBMIT] {
            assert_eq!(service.statement_time(path), None, "{path}");
        }

        // An expired call is refused before it acquires any scan permit.
        let expired = admitted_for(Some("500m")).await;
        service.0.monotonic.sleep_until(expired.deadline().unwrap()).await;
        let err = service.admit_controls(&expired, &MetadataMap::new(), true).err().unwrap();
        assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
        assert_eq!(service.scan_admission().snapshot().active_total(), 0);

        let admitted = admitted_for(Some("1H")).await;
        // Saturate bulk (cap 2 of 4 total, 2 reserved for interactive).
        let mut bulk = MetadataMap::new();
        bulk.insert(TRAFFIC_LANE_HEADER, "bulk".parse().unwrap());
        let b1 = service.admit_controls(&admitted, &bulk, true).unwrap();
        let b2 = service.admit_controls(&admitted, &bulk, true).unwrap();
        let bulk_overload = service.admit_controls(&admitted, &bulk, true).err().unwrap();
        assert_eq!(bulk_overload.code(), tonic::Code::ResourceExhausted);
        assert_eq!(
            rtdb_wire::grpc::decode_status_anomaly(&bulk_overload).unwrap().overload(),
            Some(Overload::IoLane),
        );

        // Interactive headroom (2 reserved slots) remains available under bulk saturation.
        let mut interactive = MetadataMap::new();
        interactive.insert(TRAFFIC_LANE_HEADER, "interactive".parse().unwrap());
        let i1 = service.admit_controls(&admitted, &interactive, true).unwrap();
        let i2 = service.admit_controls(&admitted, &interactive, true).unwrap();
        assert_eq!(service.scan_admission().snapshot().active_interactive, 2);
        assert_eq!(service.scan_admission().snapshot().active_bulk, 2);

        // Invalid lane header fails closed before touching scan permits.
        let mut invalid = MetadataMap::new();
        invalid.insert(TRAFFIC_LANE_HEADER, "priority-zero".parse().unwrap());
        assert_eq!(service.admit_controls(&admitted, &invalid, true).err().unwrap().code(), tonic::Code::InvalidArgument);

        drop((b1, b2, i1, i2));
        assert_eq!(service.scan_admission().snapshot().active_total(), 0);
    }

    #[tokio::test]
    async fn run_until_aborts_pending_work_when_grpc_timeout_expires() {
        let monotonic = rtdb_effects::system::monotonic();
        let admitted = admitted_root().await;

        let deadline = monotonic.now().saturating_add(Duration::from_millis(15));
        let err = run_until(&admitted, monotonic.as_ref(), Some(deadline), std::future::pending::<()>(), RefusalEffect::NotApplied)
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
    }
}
