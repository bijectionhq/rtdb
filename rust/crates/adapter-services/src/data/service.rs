//! The passive tonic gRPC service `rtdb.v1.Rtdb` (Pass N §3.3): typed-table reads, submits, the typed change
//! feed and keyed system reads, served on the pool's one HTTP/2 listener
//! behind the shared admission ([`rtdb_grpc::admission`]).
//!
//! Each RPC decodes its typed request, resolves the database its `database` field names (on this node's catalog, or
//! through pool ingress, which may relay a writer call to the writer's node over [`rtdb_adapter_api::RtdbClient`]),
//! binds the call to that database under the admitted principal and the request's `writer_epoch`, and answers through
//! the unary executors or a streaming protocol driver. Bound replies are re-checked against the call's
//! attachment before it leaves.

use rtdb_value::error::public;
use crate::protocol::charge;
use rtdb_adapter_server::{streaming_route, unary_route};

pub(crate) mod feed_codec;
use feed_codec::{Delivery, peer_changes};
pub(in crate::data) mod page_release;
mod unary;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unary_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod call_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod index_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod parked_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod service_step;
#[path = "service_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod service_w50_step;
#[path = "service_w45_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod service_w45_step;
use call_step::{IndexFailure, Listener, Needed, ReplyKind, Values, carried, enters_scoped, has, reads_parked};
use index_step::{Asked, Named, Served, serve};
use parked_step::parked_read_eligible;
use super::writer_step::{Entry, Needs, WriterVerb, enter, needs, read_needs, reopens};
use unary::{UnaryRequest, WriterRoute, relay_effect};
use unary_step::UnaryBudget;
mod sealed;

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
use rtdb_adapter_api::{RtdbClient, rpc, v1};
use rtdb_wire::rtdb_paths;
use rtdb_auth::Right;
use rtdb_wire::grpc::TRAFFIC_LANE_HEADER;
use rtdb_budget::{
    memory::MemoryReservation,
    traffic_lane::{DEFAULT_MAX_CONCURRENT_SCANS, LaneConcurrencyGate, LaneConcurrencyLimits, LanePermit, TrafficLane},
};
use rtdb_history::attachment::read_bound::ReadConsistency;
use rtdb_domain::relay::relay_witness::RelayWitness;
use rtdb_database::delivery::{parse_relay_witness_header, relay_witness_header};
use crate::cell::heads::route::{BoundHeads, NodeHeads, OwnerFeedOpen, OwnerFeedPort};
use crate::verbs;
use crate::protocol::{
    continuation, DecodedSubmit, ReadStream, RefusalEffect, Verb, effect_for,
    change_feed::FeedFrame,
    release::UnaryAnswer,
    renewed::Renewed,
    proto::{self, Reason},
    status::{
        cancelled_status, forbidden_status, internal_status, read_status, settled_refusal, status_from_anomaly,
        RefusalVerbExt as _, WriteRefused, WriteStatus, status_from_external, status_from_refusal, unavailable_status, unsupported_status, write_of,
    },
};
use rtdb_auth::bearer::BearerAdmission;
use rtdb_grpc::admission::{Admitted, AdmittedRoutes, Route};
use rtdb_grpc::origin::DELEGATION_HEADER;
use rtdb_identity::network_caps::{CellChannel, RelaySession};
use rtdb_database::delivery::adapter::AdapterReadDelivery;
use rtdb_database::serving::{ServingAttachment, ServingCatalog, check_attachment};
use bijection_effects::{Monotonic, RelayAnchor, Tick, WallClock};
use rtdb_query::sections::read::ReadReport;
use {rtdb_storage_encoding::coord::{Cut, DatabaseId}, rtdb_value::{ending::{Stop, WriteState}, error::Anomaly}, rtdb_domain::scope::{ScopeFilter}};
use rtdb_wire::pool_relay::OWNER_RELAY_FEATURE;
use tonic::{
    Request, Response, Status, Streaming,
    body::Body,
    metadata::MetadataMap,
    server::NamedService,
    transport::Channel,
};
#[cfg(test)]
use tower::Service;

use super::adapter::{AdapterIngress, Call, FeedPort, Serves, FollowerFanout, ReadCall, ReadIndexRouting, ReaderTarget, Reading, SuspendedReader, WriteCall, WriterTarget, right_of};
use crate::protocol::decode::data::{DecodedChangesOpen, DecodedEraseStatus, DecodedRaiseFloor, DecodedRead, DecodedReadIndex, read_codec, ReadFrame, checked_codec, keyed_codec, require_read_request_budget};
use crate::protocol::read_step::{PageCut, ReadCut, ReadPath, ReadSeat, may_leave, read_path, read_seat, reader_bounds, relayed_cut};
use rtdb_adapter_api::typed::ReadAt;

/// The largest request or reply message the service decodes or encodes.
pub const MAX_MESSAGE_BYTES: usize = crate::protocol::change_feed::MAX_GRPC_MESSAGE_BYTES;
const READ_INDEX_HEADER: &str = "x-rtdb-read-index-bin";
const READ_INDEX_SIGNED_CUT_HEADER: &str = "x-rtdb-read-index-signed-cut-bin";

type PageDelivery = Arc<Mutex<Option<Arc<dyn AdapterReadDelivery>>>>;

/// One local stream keeps its attachment and ingress admission through the final handoff.
struct LocalRead {
    service: RtdbService,
    admitted: Admitted,
    release: Arc<ReadCall>,
    deadline: Option<Tick>,
    delivery: PageDelivery,
    _held: Held,
}

type Replies<T> = BoxStream<'static, Result<T, Status>>;
/// What a node's data service reaches beyond the bound database: every call drives the bound database's session
/// attachment directly.
#[derive(Clone)]
pub enum DataRoutes {
    /// A node serving only its own catalog: a request is served on the database its catalog attaches under the name,
    /// the data directory reads are refused `Unsupported`.
    Catalog,
    /// A pool member.
    Pool(PoolData),
}

/// A pool member's data routes.
#[derive(Clone)]
pub struct PoolData {
    /// Each request is routed by its `database` field, read locally and written on, or relayed to, the database's writer.
    pub ingress: Arc<dyn AdapterIngress>,
    /// Batched sealed changes.
    pub heads: Arc<NodeHeads>,
}

struct Inner {
    catalog: Arc<dyn ServingCatalog>,
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
    routes: DataRoutes,
    /// Lane-isolated scan/read concurrency gate preserving interactive headroom under bulk/background saturation.
    scan_admission: Arc<LaneConcurrencyGate>,
    /// How long one read may take. It bounds a read whose caller states no deadline, or a later one.
    read_time: Duration,
}

/// The passive tonic service of `rtdb.v1.Rtdb`. The listener serves it only behind its admission
/// ([`rtdb_grpc::admission::AdmissionLayer::admit`]).
#[derive(Clone)]
pub struct RtdbService(Arc<Inner>, Option<Arc<dyn rpc::Statements>>);

impl LocalRead {
    fn replies(
        self, first: v1::QueryFrame, first_view: Option<Arc<dyn AdapterReadDelivery>>, eligible: bool, mut replies: Replies<v1::QueryFrame>,
    ) -> Replies<v1::QueryFrame> {
        Box::pin(async_stream::try_stream! {
            self.release_first(first_view, eligible).await?;
            self.trace_page(&first);
            yield first;
            while let Some(reply) = self.next_page(&mut replies).await? {
                yield reply;
            }
        })
    }

    async fn release_first(&self, first_view: Option<Arc<dyn AdapterReadDelivery>>, eligible: bool) -> Result<(), Status> {
        let database = self.release.database();
        let bound = self.release.database_id();
        let service = &self.service;
        let scoped = self.release.writer_epoch.is_some();
        if let Some(view) = first_view {
            service.check_page(&self.admitted, &self.release, view.as_ref()).await?;
            // With zero followers the serving writer must still publish
            // demand. Certified pages counted at ReadIndex never enter here.
            if let Some(routing) = service_step::demand_route(eligible, database.catalog().is_some(), service.read_indexes()) {
                routing.count_certified(bound, service.0.monotonic.now());
            }
        } else if !scoped {
            service.check_serving(&self.admitted, &self.release).await?;
        }
        Ok(())
    }

    async fn next_page(&self, replies: &mut Replies<v1::QueryFrame>) -> Result<Option<v1::QueryFrame>, Status> {
        use call_step::{Handoff, read_handoff};
        let service = &self.service;
        let Some(reply) = next_until(
            &self.admitted, service.0.monotonic.as_ref(), self.deadline, replies, RefusalEffect::NotApplied,
        ).await? else { return Ok(None) };
        Self::between_pages().await;
        let view = self.delivery.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
        match read_handoff(view, read_reply_kind(&reply)) {
            Handoff::Grant(view) => {
                service.check_page(&self.admitted, &self.release, view.as_ref()).await?;
                self.trace_page(&reply);
            }
            Handoff::Refusal => service.check_replica_delivery(&self.admitted, self.release.database()).await?,
            Handoff::Fault => Err(ungranted())?,
        }
        Ok(Some(reply))
    }

    async fn between_pages() {
        if rtdb_buggify::buggify!("adapter_server.data.yield_between_pages", 100_000) {
            rtdb_effects::yield_now().await;
        }
    }

    fn trace_route(&self) -> &'static str {
        match self.release.database() {
            Reading::Catalog(_) => "catalog",
            Reading::Replica { read, .. } => match read.cut() {
                rtdb_history::attachment::read_bound::ReplicaCut::Certified(_) => "certified",
                rtdb_history::attachment::read_bound::ReplicaCut::Exact(_) => "exact",
                rtdb_history::attachment::read_bound::ReplicaCut::AtLeast(_) => "at_least",
            },
        }
    }

    fn trace_page(&self, reply: &v1::QueryFrame) {
        if let Some(v1::query_frame::Outcome::Page(page)) = &reply.outcome
            && let Some(cut) = &page.cut
        {
            let route = self.trace_route();
            tracing::debug!(node = ?self.service.ingress().and_then(|ingress| ingress.serving_node()),
                route, position = ?cut.position, "RTDB read page handed to transport");
        }
    }
}

impl RtdbService {
    /// `bearers` is the listener admission's ([`rtdb_grpc::admission::AdmissionLayer::bearers`]).
    pub fn new(
        catalog: Arc<dyn ServingCatalog>,
        monotonic: Arc<dyn Monotonic>,
        wall: Arc<dyn WallClock>,
        routes: DataRoutes,
        bearers: Option<BearerAdmission>,
        read_time: Duration,
    ) -> Self {
        Self::with_scan_admission(
            catalog,
            monotonic,
            wall,
            routes,
            bearers,
            LaneConcurrencyGate::with_total(DEFAULT_MAX_CONCURRENT_SCANS),
            read_time,
        )
    }

    pub fn with_scan_admission(
        catalog: Arc<dyn ServingCatalog>,
        monotonic: Arc<dyn Monotonic>,
        wall: Arc<dyn WallClock>,
        routes: DataRoutes,
        bearers: Option<BearerAdmission>,
        scan_admission: Arc<LaneConcurrencyGate>,
        read_time: Duration,
    ) -> Self {
        Self(Arc::new(Inner { catalog, monotonic, wall, routes, scan_admission, read_time }), None)
    }

    pub fn with_statements(mut self, statements: impl rpc::Statements + 'static) -> Self {
        self.1 = Some(Arc::new(statements));
        self
    }

    fn statements(&self) -> Result<&dyn rpc::Statements, Status> {
        self.1.as_deref().ok_or_else(|| unsupported_status("sql", "SQL is not configured on this listener"))
    }

    pub fn scan_admission(&self) -> &Arc<LaneConcurrencyGate> {
        &self.0.scan_admission
    }
}

/// Only the answering pool labels an operational result that has already passed its own release checks.
/// The ingress never takes this classification from caller metadata.
pub(crate) const SYSTEM_RESULT: &str = "x-rtdb-system-result";

impl NamedService for RtdbService {
    const NAME: &'static str = rtdb_paths::SERVICE;
}

impl AdmittedRoutes for RtdbService {
    fn route(path: &str) -> Option<Route> {
        match path {
            rtdb_paths::TRANSACT => Some(Route::Writer),
            rtdb_paths::QUERY => Some(Route::Read),
            rtdb_paths::CAPABILITIES | rtdb_paths::TX_STATUS => Some(Route::Ordinary),
            rtdb_paths::CHANGES => Some(Route::OwnerChanges),
            _ => None,
        }
    }

    fn refusal(path: &str, status: Status) -> Status {
        match Verb::from_path(path) {
            Some(verb) => WriteStatus::before(verb, status).into_status(),
            None => status_from_external(status, RefusalEffect::NotApplied),
        }
    }

    fn write_state(path: &str) -> WriteState {
        write_of(path)
    }

    fn stopped(stop: Stop, write: WriteState) -> Status {
        match stop {
            Stop::StatementTime => read_time_status(RefusalEffect::NotApplied),
            Stop::CallDeadline | Stop::Cancel | Stop::NodeStop =>
                status_from_anomaly(rtdb_grpc::status::stopped(stop, write), RefusalEffect::NotApplied),
        }
    }

    /// The read time of the node ends each call that reads rows and answers. A caller may state no deadline, and what such a
    /// call holds, its memory, its cut and its place among the reads, is held until it ends.
    /// A feed and a watch wait for what is not written yet, and the time of a write is its caller's.
    fn statement_time(&self, path: &str) -> Option<Duration> {
        matches!(path, rtdb_paths::QUERY).then_some(self.0.read_time)
    }
}

/// A typed read, as far as it decides where it runs.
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
    crate::protocol::decode_status_refusal(status).is_some_and(|refusal| matches!(refusal.reason(), Some(Reason::Suspended(_))))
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

fn check_opening(admitted: &Admitted, monotonic: &dyn Monotonic, cutoff: Tick, effect: RefusalEffect) -> Result<(), Status> {
    let in_time = call_step::time_left(cutoff.checked_duration_since(monotonic.now()).map(|left| left.as_nanos()));
    match call_step::opening(admitted.cancellation().is_cancelled(), in_time) {
        call_step::Opening::Runs => Ok(()),
        call_step::Opening::Cancelled => Err(cancelled_status(effect)),
        call_step::Opening::Over => Err(over_status(admitted, effect)),
    }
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
    check_opening(admitted, monotonic, cutoff, effect)?;
    tokio::select! {
        biased;
        _ = admitted.cancellation().cancelled() => Err(cancelled_status(effect)),
        status = expiry_status(admitted, monotonic, cutoff, effect) => Err(status),
        output = work => Ok(output),
    }
}

async fn expiry_status(admitted: &Admitted, monotonic: &dyn Monotonic, cutoff: Tick, effect: RefusalEffect) -> Status {
    monotonic.sleep_until(cutoff).await;
    over_status(admitted, effect)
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
    rtdb_grpc::traffic_lane::parse(metadata).map_err(|why| invalid_request_status(why))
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
    /// round of the database it reads.
    Origin(Arc<dyn Serves>),
    /// This node serves the feed from the archive of a sealed database for a routed caller: as [`Self::Origin`], with the
    /// keeper round of the log that the archive keeps.
    Archive(sealed::ArchiveSource),
}

/// Distinguish control messages from checked change pages.
fn released_feed(
    mut feed: Replies<FeedFrame>, witness: FeedWitness,
) -> Replies<Delivery> {
    Box::pin(async_stream::try_stream! {
        while let Some(frame) = feed.next().await {
            match frame? {
                FeedFrame::Control(reply) => {
                    let delivery = control_delivery(reply, &witness).await?;
                    yield delivery;
                }
                FeedFrame::Released(replies) => {
                    let source = frame_witness(&witness).await?;
                    for reply in replies.into_value() {
                        yield batch_delivery(reply, source.clone())?;
                    }
                }
            }
        }
    })
}

fn batch_delivery(reply: v1::ChangesFrame, source: service_step::FrameSource<RelayWitness>) -> Result<Delivery, Status> {
    let witness = service_step::frame_delivery(source, None).map_err(|_| relay_read_deadline())?;
    Ok(Delivery::changes(reply, witness))
}

async fn control_delivery(reply: v1::ChangesFrame, witness: &FeedWitness) -> Result<Delivery, Status> {
    if crate::protocol::change_feed::answers(&reply) {
        return Err(internal_status("A change feed answer was sent as a control message", RefusalEffect::NotApplied));
    }
    let source = frame_witness(witness).await?;
    let witness = service_step::frame_delivery(source, None).map_err(|_| relay_read_deadline())?;
    Ok(Delivery::changes(reply, witness))
}

/// Sample the serving keeper once per control reply or checked batch.
async fn frame_witness(
    witness: &FeedWitness,
) -> Result<service_step::FrameSource<RelayWitness>, Status> {
    use service_step::FrameSource;
    Ok(match witness {
        FeedWitness::Unrouted => FrameSource::Unrouted,
        FeedWitness::Origin(database) => FrameSource::Origin(origin_witness(database.serving()).await?),
        FeedWitness::Archive(source) => FrameSource::Origin(source.witness().await?),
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
                    // The receiver lives only as long as the relayed reply stream.
                    drop(failure.send(error));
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
    mut replies: Replies<Delivery>, session: RelaySession, anchor: RelayAnchor,
    monotonic: Arc<dyn Monotonic>, routed: bool,
) -> Replies<Delivery> {
    Box::pin(async_stream::try_stream! {
        let mut held: Option<RelayWitness> = None;
        while let Some(reply) = replies.next().await {
            let (delivery, judged) = relay_delivery(reply?, held, &session, &anchor, &monotonic, routed)?;
            held = Some(judged);
            yield delivery;
        }
    })
}

fn relay_delivery(
    delivery: Delivery, held: Option<RelayWitness>, session: &RelaySession, anchor: &RelayAnchor,
    monotonic: &Arc<dyn Monotonic>, routed: bool,
) -> Result<(Delivery, RelayWitness), Status> {
    let Delivery { reply, witness } = delivery;
    let arrived = witness.ok_or_else(relay_read_deadline)?;
    let judged = held.map_or(arrived, |held| held.meet(&arrived));
    check_relay(session, judged, anchor, monotonic).ok_or_else(relay_read_deadline)?;
    let source = service_step::relay_source(routed);
    let witness = service_step::frame_delivery(source, Some(arrived)).map_err(|_| relay_read_deadline())?;
    Ok((Delivery { reply, witness }, judged))
}

fn needed(feature: &str) -> Needed {
    match feature {
        OWNER_RELAY_FEATURE => Needed::OwnerFeeds,
        _ => Needed::Nothing,
    }
}

fn advertised_capabilities(owner_feeds: bool) -> v1::Capabilities {
    let mut reply = verbs::capabilities();
    reply.features.retain(|name| has(Listener { owner_feeds }, needed(name)));
    reply
}

fn require_features(metadata: &MetadataMap, owner_feeds: bool) -> Result<(), Status> {
    require_data_features(metadata.as_ref(), |name| has(Listener { owner_feeds }, needed(name)))
}

/// Opens a data client over the peer relay to the writer's node.
async fn relay_to_peer(peer: CellChannel) -> Result<RtdbClient<Channel>, Status> {
    let channel = relay_channel(peer).await?;
    Ok(RtdbClient::new(channel)
        .max_decoding_message_size(MAX_MESSAGE_BYTES).max_encoding_message_size(MAX_MESSAGE_BYTES))
}

async fn relay_channel(peer: CellChannel) -> Result<Channel, Status> {
    rtdb_grpc::client::channel(tonic::transport::Endpoint::from_static("http://data-relay"), peer.into_stream()).await
        .map_err(|_| unavailable_status("The writer relay did not connect", RefusalEffect::NotApplied))
}

/// The one check of what a caller holds before a data call opens anything. `whole` says that the call needs a caller that sees
/// every row of the database, which a capability has to show as a configured account does.
fn authorize(admitted: &Admitted, name: &str, needed: Right, whole: bool, pool: Option<&str>) -> Result<(), Status> {
    let principal = admitted.principal();
    let capability = principal.role_session();
    authorize_configured_principal(principal, capability.is_some(), name, needed, pool.is_some())?;
    // A birth-gated Erase is decided at the exact birth when the call binds its attachment.
    let holds = service_step::capability_holds_right(capability.is_some(), capability.is_some_and(|c| c.held_rights().contains(needed)));
    let of_pool = service_step::capability_matches_pool(
        pool.is_some(),
        capability.is_some(),
        pool.zip(capability).map(|(p, c)| c.pool().as_str() == p) == Some(true),
    );
    let every_row = principal.reader_scope(name) == ScopeFilter::Database;
    match enter(holds, whole, every_row, pool.map(|_| !name.is_empty()), of_pool) {
        Entry::Admitted => Ok(()),
        Entry::HidesRows => Err(pre(rtdb_trust::principal::hides_rows())),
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
        Entry::HidesRows => pre(rtdb_trust::principal::hides_rows()),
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
    for header in ["authorization", TRAFFIC_LANE_HEADER] {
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
fn read_request_bytes(request: &mut v1::QueryRequest) -> usize {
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
    let values = metadata.get_all(DELEGATION_HEADER);
    let mut values = values.iter();
    let first = values.next().and_then(|value| parse_relay_witness_header(value.to_str().ok()?));
    service_step::single_witness(first, values.next().is_some())
}

/// Puts `witness` on a routed answer's response metadata, in place of any other.
pub(crate) fn set_relay_witness(metadata: &mut MetadataMap, witness: &RelayWitness) -> Result<(), Status> {
    let value = relay_witness_header(witness).parse().map_err(|_| relay_read_deadline())?;
    metadata.insert(DELEGATION_HEADER, value);
    Ok(())
}

pub(crate) async fn origin_witness(database: &rtdb_database::serving::HostedDatabase) -> Result<RelayWitness, Status> {
    database.relay_witness().await.map_err(pre)
}

/// Judge the peer credential and origin witness together at receipt.
pub(crate) fn check_relay(
    peer: &RelaySession, witness: RelayWitness, anchor: &RelayAnchor, monotonic: &Arc<dyn Monotonic>,
) -> Option<RelayWitness> {
    let (_, _, counted) = anchor.observe(monotonic)?;
    rtdb_domain::relay::release_allowance(&witness, counted, peer.answer().credential_fence_us())?;
    Some(witness)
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
    let decision = carried(relayed, certificates, covers, takes, asks_cover);
    call_step::index_cover(decision).map_err(index_failure)?
        .map(|signed| decode_carried_index_values(certificate, cover, signed)).transpose()
}

fn index_failure(failure: IndexFailure) -> Status {
    match failure {
        IndexFailure::MissingIndex => invalid_request_status("A signed cut requires its peer read index"),
        IndexFailure::Untrusted => forbidden_status("A read index requires a pool peer relay"),
        IndexFailure::InvalidIndex => invalid_request_status("A certified read carries one peer read index"),
        IndexFailure::InvalidCover => invalid_request_status("A peer read index carries at most its requested signed cut"),
    }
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

fn read_reply_kind(reply: &v1::QueryFrame) -> ReplyKind {
    match &reply.outcome {
        Some(v1::query_frame::Outcome::Page(_)) => ReplyKind::Page,
        Some(v1::query_frame::Outcome::Refusal(_)) => ReplyKind::Refusal,
        Some(v1::query_frame::Outcome::Lookup(_) | v1::query_frame::Outcome::ArrowIpc(_) | v1::query_frame::Outcome::Trailer(_)) | None => ReplyKind::Unnamed,
    }
}

fn ungranted() -> Status {
    internal_status("A read reply has no delivery grant", RefusalEffect::NotApplied)
}

fn index_question(at: ReadAt) -> Asked {
    match at {
        ReadAt::Head => Asked::Head,
        ReadAt::Exact(position) => Asked::Exact(position),
        ReadAt::AtLeast(_) | ReadAt::Speculative => Asked::Uncertified,
    }
}

fn served_position(served: Served) -> Result<u64, Status> {
    match served {
        Served::At(position) => Ok(position),
        Served::AnotherHead => Err(invalid_request_status("The requested head belongs to another database")),
        Served::AnotherPosition => Err(invalid_request_status("The requested position belongs to another database")),
        Served::Outside => Err(invalid_request_status("The read selector is outside the writer certificate")),
    }
}

fn peer_read_index(relayed: bool, metadata: &MetadataMap, request: &DecodedRead) -> Result<Option<CertifiedCut>, Status> {
    let Some((basis, signed_cut)) = carried_index(relayed, metadata, !request.describes, request.signed_cut.is_some())? else {
        return Ok(None);
    };
    // The peer supplies the actual writer tip. Only a scoped exact request
    // may select an older prefix, and only on the same database.
    let asked = index_question(request.at);
    let named = index_step::named_database(
        request.database.map(|id| u128::from_be_bytes(id.0)), u128::from_be_bytes(basis.database_id()),
    );
    let position = served_position(serve(asked, named, request.writer_epoch.is_some(), basis.position()))?;
    let basis = Cut::new(basis.database_id(), position);
    Ok(Some(CertifiedCut { basis, signed_cut }))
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
    match admitted.principal().role_session() {
        Some(capability) if !capability.rights().contains(Right::Read) => {
            Err(forbidden_status("The capability does not grant read access"))
        }
        _ => Ok(()),
    }
}

impl RtdbService {
    fn supports_owner_feeds(&self) -> bool {
        matches!(&self.0.routes, DataRoutes::Pool(routes) if routes.heads.supports_owner_feeds())
    }

    fn require_features(&self, metadata: &MetadataMap) -> Result<(), Status> {
        require_features(metadata, self.supports_owner_feeds())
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
    ) -> Result<proto::CertifiedIndex, Status> {
        let database = reading.database_id();
        request.require_database(database).map_err(read_index_refusal)?;
        let index = run(admitted, reading.certify_read_index(), RefusalEffect::NotApplied).await?.map_err(read_index_refusal)?;
        let position = service_step::index_position(index.database_id() == database.0, index.position())
            .map_err(|()| internal_status("The writer certified another database", RefusalEffect::NotApplied))?;
        let signed_cut = if request.want_signed_cut {
            run(admitted, reading.signed_cut(position), RefusalEffect::NotApplied).await?
        } else {
            None
        };
        self.check_read(admitted, reading.database())?;
        let fanout = routing.count_certified(database, self.0.monotonic.now());
        Ok(proto::CertifiedIndex {
            database_id: to_wire(database),
            position: Some(position),
            followers: fanout.width.get(),
            ticket: fanout.ticket,
            signed_cut,
        })
    }

    async fn certify_index(&self, request: Request<proto::IndexedQuery>) -> Result<Response<proto::CertifiedIndex>, Status> {
        let UnaryRequest { admitted, body, .. } = self.unary_request(request, UnaryBudget::Uncharged)?;
        let routing = match (service_step::certify_read_index_admitted(admitted.origin().relayed, self.read_indexes().is_some()), self.read_indexes()) {
            (service_step::CertifyAdmit::Admitted, Some(routing)) => routing,
            (service_step::CertifyAdmit::NotRelayed, _) => return Err(forbidden_status("A read index requires a pool peer relay")),
            _ => return Err(forbidden_status("This process certifies no pool read index")),
        };
        let _charged = charge(admitted.memory(), body.encoded_len(), 1)?;
        let request = DecodedReadIndex::try_from(body)?;
        let Placed::Here(reading, _held) = self.at_writer(&admitted, &request.name, request.writer_epoch).await? else {
            return Err(unavailable_status("The certifying writer is no longer here", relay_effect(Verb::Query)));
        };
        Ok(Response::new(self.certify_here(&admitted, &reading, &request, routing).await?))
    }

    async fn obtain_read_index(
        &self, admitted: &Admitted, request: DecodedReadIndex, metadata: &MetadataMap, routing: &dyn ReadIndexRouting,
    ) -> Result<(CertifiedCut, FollowerFanout), Status> {
        let certificate = match self.at_writer(admitted, &request.name, request.writer_epoch).await? {
            Placed::Here(reading, _held) => self.certify_here(admitted, &reading, &request, routing).await?,
            Placed::Peer(peer) => {
                let mut client = relay_to_peer(peer).await?;
                run(admitted, client.read_lookup(relayed(metadata, request.to_wire())), RefusalEffect::NotApplied).await?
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

    async fn place_parked_read(&self, admitted: &Admitted, route: &ReadRoute<'_>) -> Result<Option<ReadPlaced>, Status> {
        if !parked_read_eligible(route.seat == ReadSeat::Writer, route.writer_epoch.is_some(), route.want_signed_cut, route.index.is_some()) {
            return Ok(None);
        }
        let Some(ingress) = self.ingress() else { return Ok(None) };
        self.admit_needs(admitted, route.name, read_needs(false))?;
        let (exact, minimum) = reader_bounds(route.at);
        let bound = ReadConsistency::of(None, exact, minimum);
        let required = parked_step::minimum(bound);
        let snapshot = ingress.parked_reader(route.name, admitted.principal(), route.database, required).await.map_err(pre)?;
        let Some(snapshot) = snapshot else { return Ok(None) };
        route.database.map(|expected| crate::protocol::database::admit(snapshot.basis.database, &expected.0))
            .transpose().map_err(read_index_refusal)?;
        let read = parked_step::bind(bound, snapshot.basis);
        let reading = Reading::Replica {
            attachment: snapshot.attachment, read, name: route.name.to_owned(), signed_cut: None,
        };
        let call = self.unbound(admitted, None).bind_read(reading).map_err(pre)?;
        Ok(Some(ReadPlaced::Here(call, Held { _ingress: Some(snapshot.hold) })))
    }

    /// Opens a read where [`read_path`] sends it. The writer of a suspended database refuses to certify a head, and then a
    /// head read that names no writer epoch is answered from the parked head.
    async fn place_read(&self, admitted: &Admitted, metadata: &MetadataMap, route: ReadRoute<'_>) -> Result<ReadPlaced, Status> {
        if let Some(placed) = self.place_parked_read(admitted, &route).await? { return Ok(placed); }
        let name = route.name;
        let (head, certified, at_epoch) = (matches!(route.at, ReadCut::Head), route.seat == ReadSeat::Certified, route.writer_epoch.is_some());
        let refused = match self.place_serving_read(admitted, metadata, route).await {
            Err(refused) if reads_parked(names_suspension(&refused), head, certified, at_epoch) => refused,
            placed => return placed,
        };
        self.place_suspended(admitted, name, refused).await
    }

    async fn place_suspended(&self, admitted: &Admitted, name: &str, refused: Status) -> Result<ReadPlaced, Status> {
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
            ReadPath::Writer => self.at_writer_for(admitted, name, writer_epoch, at == ReadCut::Speculative).await?,
            ReadPath::Certified(index) => return self.place_certified_here(admitted, name, writer_epoch, index).await,
            ReadPath::Follower => {
                let ask = DecodedReadIndex { name: name.to_owned(), database, writer_epoch, want_signed_cut };
                return self.place_follower(admitted, ask, metadata, at).await;
            }
            ReadPath::Open => self.reader(admitted, name, writer_epoch, at, want_signed_cut).await?,
        };
        Ok(placed_to_read_placed(placed))
    }

    async fn place_follower(
        &self, admitted: &Admitted, ask: DecodedReadIndex, metadata: &MetadataMap, at: ReadCut,
    ) -> Result<ReadPlaced, Status> {
        let candidates = self.read_indexes().map(|routing| (routing.has_read_followers(), routing));
        let Some(routing) = service_step::routing_candidate(candidates) else {
            let placed = self.reader(admitted, &ask.name, ask.writer_epoch, at, ask.want_signed_cut).await?;
            return Ok(placed_to_read_placed(placed));
        };
        let (index, fanout) = self.obtain_read_index(admitted, ask, metadata, routing).await?;
        let (exact, _) = reader_bounds(at);
        let (index, fanout) = index_step::follower_index(exact, index.basis.position(), (index, fanout))
            .ok_or_else(|| unavailable_status("The writer has not certified the requested position", RefusalEffect::NotApplied))?;
        let follower = routing.certified_follower(DatabaseId(index.basis.database_id()), fanout, admitted.origin()).await.map_err(pre)?;
        Ok(ReadPlaced::Peer(follower, Some(index)))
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
        let read = rtdb_history::attachment::read_bound::ReplicaRead::from_read_index(basis);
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
                if let Some(capability) = admitted.principal().role_session() {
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
    fn replica_read(epoch: Option<u64>, at: ReadCut, signed: bool) -> Option<rtdb_history::attachment::read_bound::ReplicaRead> {
        let (exact, at_least) = reader_bounds(at);
        let bounded = match ReadConsistency::of(epoch, exact, at_least) {
            ReadConsistency::Bounded(read) => Some(read),
            ReadConsistency::Linearizable => None,
        };
        service_step::replica_bound(signed, bounded)
    }

    async fn reader(
        &self, admitted: &Admitted, name: &str, writer_epoch: Option<u64>, at: ReadCut, want_signed_cut: bool,
    ) -> Result<Placed<ReadCall>, Status> {
        let Some(read) = Self::replica_read(writer_epoch, at, want_signed_cut) else {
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
                    needs, error.has_detail(public::SUSPENDED), writer_epoch.is_some(),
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
    fn heads(&self, admitted: &Admitted, writer_epoch: Option<u64>) -> Result<BoundHeads, Status> {
        match &self.0.routes {
            DataRoutes::Pool(pool) => Ok(pool.heads.bind(Arc::clone(admitted.principal()), writer_epoch)),
            DataRoutes::Catalog => Err(unsupported_status("data.directory", "Data directory reads are not served on this listener")),
        }
    }

    async fn system_lookup(
        &self, request: Request<v1::QueryRequest>, query: proto::SystemQuery,
    ) -> Result<Response<proto::lookup_rows::Rows>, Status> {
        use proto::{lookup_rows::Rows, system_query::Keys};

        let keys = query.keys.filter(|keys| query.table == keys.table())
            .ok_or_else(|| invalid_request_status("Expected the system table matching these keys"))?;
        Ok(match keys {
            Keys::ErasureStatus(keys) => self.erase_status(request.map(|_| keys)).await?.map(Rows::ErasureStatus),
            Keys::RetainedFloor(keys) => self.retained_floor(request.map(|_| keys)).await?.map(Rows::RetainedFloor),
        })
    }

    fn lookup_result(rows: &proto::lookup_rows::Rows) -> service_w45_step::LookupResult<bytes::Bytes> {
        use proto::lookup_rows::Rows;
        use service_w45_step::LookupResult;

        match rows {
            Rows::Indexed(index) => LookupResult::Indexed(index.database_id.clone()),
            Rows::ErasureStatus(status) => LookupResult::ErasureStatus(status.database_id.clone()),
            Rows::RetainedFloor(floor) => LookupResult::RetainedFloor(floor.database_id.clone()),
        }
    }

    async fn lookup(
        &self, request: Request<v1::QueryRequest>, lookup: v1::query_request::Lookup,
    ) -> Result<Response<Replies<v1::QueryFrame>>, Status> {
        use proto::lookup_rows::Rows;
        use v1::query_request::Lookup;

        // An inspection has its own authority and cut. Never silently discard a constraint from a row read.
        if request.get_ref() != &v1::QueryRequest::default() {
            return Err(invalid_request_status("A lookup must be the entire Read"));
        }
        let mut response = match lookup {
            Lookup::Indexed(query) => self.certify_index(request.map(|_| query)).await?.map(Rows::Indexed),
            Lookup::System(query) => self.system_lookup(request, query).await?,
        };
        let result = Self::lookup_result(response.get_ref());
        if service_w45_step::operational(&result) {
            response.metadata_mut().insert(SYSTEM_RESULT, tonic::metadata::MetadataValue::from_static("operational"));
        }
        let database_id = service_w45_step::database_id(result);
        Ok(response.map(|rows| {
            let lookup = proto::LookupRows { rows: Some(rows) };
            let reply = v1::QueryFrame { database_id, outcome: Some(v1::query_frame::Outcome::Lookup(lookup)) };
            futures::stream::iter([Ok(reply)]).boxed()
        }))
    }

    /// Admit the operation before either frontend can bind a database or submit work.
    /// The original request retains the authenticated extensions for session binding.
    fn admit_program<T>(&self, request: &Request<T>, verb: Verb) -> Result<(Admitted, RequestControls), Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(request)?;
        let controls = self.admit_controls(&admitted, request.metadata(), verb.needs_scan_permit())?;
        Ok((admitted, controls))
    }

    async fn query(&self, mut request: Request<v1::QueryRequest>) -> Result<Response<Replies<v1::QueryFrame>>, Status> {
        use v1::QueryProgram;
        let body = request.get_ref();
        body.check_bytes(body.encoded_len())?;
        let program = body.program().ok_or_else(|| invalid_request_status("Query requires one program with its own options"))?;
        if let Some(lookup) = request.get_mut().lookup.take() {
            return self.lookup(request, lookup).await;
        }

        let report = ReadReport::from(request.get_ref().report_work);
        let continues = rtdb_adapter_api::typed::continues(&request.get_ref().queries);
        let refused = |error| continuation::told_status(Verb::Query, continues, read_status(error, &report));
        let (admitted, controls) = self.admit_program(&request, Verb::Query).map_err(refused)?;
        let deadline = controls.deadline;
        let (response, charged) = match program {
            // The session cursor already owns its Arrow and request reservations.
            QueryProgram::Statement => (self.statements()?.query(request).await?, None),
            QueryProgram::Structured => {
                let (metadata, _, mut body) = request.into_parts();
                let bytes = read_reservation(read_request_bytes(&mut body), body.resume_bytes()).map_err(refused)?;
                let charged = charge(admitted.memory(), bytes, 1).map_err(refused)?;
                let response = self.route_read(admitted, metadata, body, &report, deadline).await.map_err(refused)?;
                let work = report.clone();
                let response = response.map(|replies| replies.map_err(move |error| read_status(error, &work)).boxed());
                (response, Some(charged))
            }
        };
        Ok(response.map(|replies| Self::query_replies(replies, controls, charged, report, continues)))
    }

    /// The listener owns the lane and any ingress charge through the final frame or cancellation.
    fn query_replies(
        mut replies: Replies<v1::QueryFrame>, controls: RequestControls, charged: Option<Arc<MemoryReservation>>,
        report: ReadReport, continues: bool,
    ) -> Replies<v1::QueryFrame> {
        Box::pin(async_stream::try_stream! {
            let _admission = (controls, charged);
            while let Some(reply) = replies.next().await {
                let mut reply = reply.map_err(|error| continuation::told_status(Verb::Query, continues, error))?;
                if !Self::prepare_query_reply(&mut reply, continues, &report) {
                    yield reply;
                    break;
                }
                yield reply;
            }
        })
    }

    fn prepare_query_reply(reply: &mut v1::QueryFrame, continues: bool, report: &ReadReport) -> bool {
        use v1::query_frame::Outcome;
        reply.outcome = match reply.outcome.take() {
            Some(Outcome::Refusal(refusal)) => Some(Outcome::Refusal(continuation::told(Verb::Query, continues, refusal))),
            Some(Outcome::Page(page)) => match crate::protocol::pages::bounded_read_page(page, MAX_MESSAGE_BYTES as u64) {
                Ok(page) => Some(Outcome::Page(page)),
                Err(reason) => {
                    reply.outcome = Some(Outcome::Refusal(verbs::read_refusal_with_work(Verb::Query, reason, report)));
                    return false;
                }
            },
            other => other,
        };
        true
    }

    fn bind_read_role(admitted: Admitted, request: &DecodedRead) -> Result<Admitted, Status> {
        if !admitted.principal().requires_table_check(&request.name) { return Ok(admitted); }
        let refused = || Status::permission_denied("A table role requires an explicit typed read");
        let queries = request.queries.as_ref().map_err(|_| refused())?;
        if !service_step::table_read_shape(
            request.describes, request.versions.is_some(),
            queries.iter().any(|q| !service_step::explicit_table_query(q.query.is_describe(), q.query.is_all_place_series())),
        ) {
            return Err(refused());
        }
        admitted.bind_table_read(&request.name, queries.iter().flat_map(|q| q.query.predicates()).map(|p| &p.table))
    }

    async fn route_read(
        &self, admitted: Admitted, request_metadata: MetadataMap, body: v1::QueryRequest,
        report: &ReadReport, deadline: Option<Tick>,
    ) -> Result<Response<Replies<v1::QueryFrame>>, Status> {
        let (request, opening) = self.routed_request(&body, report, deadline)?;
        let admitted = Self::bind_read_role(admitted, &request)?;
        let read_index = peer_read_index(admitted.origin().relayed, &request_metadata, &request)?;
        let seat = read_seat(request.at.into(), request.writer_epoch.is_some(), request.describes || request.records_all_place_series());
        let eligible = seat == ReadSeat::Certified;
        let route = ReadRoute {
            name: &request.name, database: request.database, writer_epoch: request.writer_epoch, at: request.at.into(), seat,
            want_signed_cut: request.signed_cut.is_some(), index: read_index,
        };
        let placed = self.place_read(&admitted, &request_metadata, route).await;
        let (reading, held) = match placed {
            Err(refused) => return self.archived_read(&admitted, request, refused, deadline).await,
            Ok(ReadPlaced::Here(reading, held)) => (reading, held),
            Ok(ReadPlaced::Peer(peer, index)) =>
                return self.relay_read(admitted, peer, request_metadata, body, request.at.into(), index, report.clone(), deadline).await,
        };
        self.local_read(admitted, deadline, request, reading, held, opening, eligible).await
    }

    fn routed_request(
        &self, body: &v1::QueryRequest, report: &ReadReport, deadline: Option<Tick>,
    ) -> Result<(DecodedRead, bool), Status> {
        let mut request = DecodedRead::try_from(body)?;
        let opening = service_step::is_opening_head_read(
            body.queries.is_empty(), request.at == ReadAt::Head, request.describes,
        );
        if let Some(remaining) = remaining_deadline(self.0.monotonic.as_ref(), deadline, RefusalEffect::NotApplied)? {
            request.wait = request.wait.min(remaining);
        }
        request.work = report.clone();
        Ok((request, opening))
    }

    async fn local_read(
        &self, admitted: Admitted, deadline: Option<Tick>, request: DecodedRead,
        reading: ReadCall, held: Held, opening: bool, eligible: bool,
    ) -> Result<Response<Replies<v1::QueryFrame>>, Status> {
        let bound = reading.database_id();
        if rtdb_buggify::buggify!("adapter_server.data.yield_before_read", 100_000) {
            rtdb_effects::yield_now().await;
        }
        // The verb yields one checked page per reply. Its custody view goes to the same reply.
        let delivery = Arc::new(Mutex::new(None));
        let published_delivery = Arc::clone(&delivery);
        let reading = Arc::new(reading);
        let release = Arc::clone(&reading);
        let version_status = Arc::new(Mutex::new(None::<Status>));
        let published_version_status = Arc::clone(&version_status);
        let mut replies: Replies<v1::QueryFrame> = Box::pin(verbs::read(
            bound,
            move |request| Self::publish_read(reading, request, published_delivery, published_version_status),
            request,
        )?);
        let (mut first, first_view) = self.first_reply(&admitted, deadline, &mut replies, &version_status, &delivery).await?;
        let announced = self.announce(&admitted, &release).await?;
        let mut metadata = MetadataMap::new();
        announced.attach(&mut metadata)?;
        self.stamp_opening(&admitted, deadline, release.database(), &announced, opening, &mut first).await?;
        let local = LocalRead {
            service: self.clone(), admitted, release, deadline, delivery, _held: held,
        };
        let replies = local.replies(first, first_view, eligible, replies);
        let mut response = Response::new(replies);
        *response.metadata_mut() = metadata;
        Ok(response)
    }

    async fn first_reply(
        &self, admitted: &Admitted, deadline: Option<Tick>, replies: &mut Replies<v1::QueryFrame>,
        version_status: &Mutex<Option<Status>>, delivery: &PageDelivery,
    ) -> Result<(v1::QueryFrame, Option<Arc<dyn AdapterReadDelivery>>), Status> {
        let first = next_until(admitted, self.0.monotonic.as_ref(), deadline, replies, RefusalEffect::NotApplied).await?
            .ok_or_else(|| internal_status("Missing adapter read reply", RefusalEffect::NotApplied))?;
        if let Some(status) = version_status.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() {
            return Err(status);
        }
        let first_view = delivery.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
        let handoff = call_step::read_handoff(first_view, read_reply_kind(&first));
        let first_view = call_step::first_view(handoff).map_err(|()| ungranted())?;
        Ok((first, first_view))
    }

    async fn publish_read(
        reading: Arc<ReadCall>, request: DecodedRead, published_delivery: PageDelivery,
        published_version_status: Arc<Mutex<Option<Status>>>,
    ) -> Result<ReadStream, Reason> {
        let read = match reading.checked_read_outcome(request).await {
            Ok(read) => read,
            Err(failure) => return Err(Self::publish_failure(failure, &published_version_status)),
        };
        let view = read.delivery;
        // Only a page that passed its final scope check publishes the view that fences its delivery.
        let chunks = read.chunks.inspect(move |page| {
            if let Some(grant) = service_step::published_view(page.is_ok(), &view) {
                *published_delivery.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::clone(grant));
            }
        });
        Ok(Box::pin(chunks) as ReadStream)
    }

    fn publish_failure(failure: super::adapter::CheckedReadFailure, published_version_status: &Mutex<Option<Status>>) -> Reason {
        use super::adapter::CheckedReadFailure;
        match failure {
            CheckedReadFailure::Reason(reason) => reason,
            CheckedReadFailure::VersionMismatch(mismatch) => {
                *published_version_status.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(status_from_refusal(
                    settled_refusal(Reason::VersionMismatch(mismatch.clone())),
                    "The versions at the read's cut differ from its expectation",
                ));
                Reason::VersionMismatch(mismatch)
            }
            CheckedReadFailure::VersionRefused { cut, refusal } => {
                let status = Self::version_refusal(cut, refusal);
                *published_version_status.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(status);
                Reason::Unavailable(proto::Empty {})
            }
        }
    }

    fn version_refusal(cut: proto::Cut, refusal: Anomaly) -> Status {
        if refusal.has_detail(public::CUT_RETIRED) {
            status_from_refusal(
                settled_refusal(Reason::CutRetired(proto::CutRetired { cut: Some(cut) })),
                refusal.message.unwrap_or_else(|| "The history of versions no longer reaches back to this cut".into()),
            )
        } else {
            pre(refusal)
        }
    }

    async fn stamp_opening(
        &self, admitted: &Admitted, deadline: Option<Tick>, database: &Reading, announced: &page_release::Announced,
        opening: bool, first: &mut v1::QueryFrame,
    ) -> Result<(), Status> {
        use call_step::{Ceiling, opening_ceiling};
        if let Some(v1::query_frame::Outcome::Page(page)) = &mut first.outcome {
            // Reuse the origin round, never a hop's elapsed-time estimate or
            // delivery deadline. A direct read can still serve without a
            // keeper round, but cannot arm a closure in that case.
            match opening_ceiling(opening, announced.ceiling_us()) {
                Ceiling::Skip => {}
                Ceiling::Announced(hi) => {
                    page.witnessed_hi_micros = Some(hi);
                    page.witnessed_lo_micros = page.witnessed_lo_micros.max(announced.floor_us());
                }
                Ceiling::Sample => {
                    self.sample_opening(admitted, deadline, database, page).await?;
                }
            }
        }
        Ok(())
    }

    async fn sample_opening(&self, admitted: &Admitted, deadline: Option<Tick>, database: &Reading, page: &mut proto::ReadPage) -> Result<(), Status> {
        let round = run_until(
            admitted, self.0.monotonic.as_ref(), deadline,
            database.serving().keeper_round(), RefusalEffect::NotApplied,
        ).await?;
        let round = service_step::opening_round(round);
        page.witnessed_hi_micros = round.map(|(_, ceiling)| ceiling);
        // What the head folded can be old on an idle database.
        page.witnessed_lo_micros = page.witnessed_lo_micros.max(round.map(|(floor, _)| floor));
        Ok(())
    }

    fn admit_unary_relay_witness(
        &self, admitted: &Admitted, session: &RelaySession, anchor: &RelayAnchor, metadata: &mut MetadataMap,
    ) -> Result<(), Status> {
        let witness = relay_witness(metadata).ok_or_else(relay_read_deadline)?;
        let checked = check_relay(session, witness, anchor, &self.0.monotonic);
        let send = service_step::unary_delivery(admitted.routed_delivery(), checked).map_err(|_| relay_read_deadline())?;
        metadata.remove(DELEGATION_HEADER);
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
    async fn changes(&self, request: Request<Streaming<v1::ChangesRequest>>) -> Result<Response<Replies<Delivery>>, Status> {
        use rtdb_adapter_api::v1::changes_request::Command;
        let (admitted, controls) = self.admit_program(&request, Verb::Changes)?;
        // A caller-supplied delegation header alone cannot select the peer codec.
        let peer = service_step::change_delivery(
            admitted.routed_delivery(), admitted.origin().relayed,
            request.extensions().get::<rtdb_grpc::origin::CellIngressConnection>().is_some(),
        ).ok_or_else(relay_read_deadline)?;
        let deadline = controls.deadline;
        let origin = admitted.origin();
        let (metadata, extensions, mut commands) = request.into_parts();
        let Some(first) = run_until(&admitted, self.0.monotonic.as_ref(), deadline, commands.message(), RefusalEffect::NotApplied).await?
            .map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?
        else {
            require_owner_scope(origin.authorized_pool.is_some(), false)?;
            return Ok(Response::new(futures::stream::empty().boxed()));
        };
        let invalid = || invalid_request_status("Changes needs one scan or an interest stream");
        let first = match first.command.ok_or_else(invalid)? {
            Command::Scan(scan) => {
                require_owner_scope(origin.authorized_pool.is_some(), false)?;
                let extra = run_until(&admitted, self.0.monotonic.as_ref(), deadline, commands.message(), RefusalEffect::NotApplied).await??;
                let scan = service_step::single_scan(scan, extra.is_some()).map_err(|()| invalid())?;
                return self.scan_changes(Request::from_parts(metadata, extensions, scan), peer).await;
            }
            command => v1::ChangesRequest { command: Some(command) },
        };
        let commands = Self::interest_commands(commands);
        Self::check_owner_command(origin.authorized_pool.is_some(), &first)?;
        self.open_changes(admitted, metadata, first, commands, deadline).await
    }

    fn check_owner_command(cross_pool: bool, first: &v1::ChangesRequest) -> Result<(), Status> {
        use v1::changes_request::Command;
        require_owner_scope(cross_pool, matches!(first.command.as_ref(), Some(Command::Open(open)) if open.owner_scope.is_some()))
    }

    fn interest_commands(commands: Streaming<v1::ChangesRequest>) -> Replies<v1::ChangesRequest> {
        use v1::changes_request::Command;
        commands.and_then(|next| futures::future::ready(match next.command {
            Some(Command::Scan(_)) | None => Err(invalid_request_status("Changes needs one scan or an interest stream")),
            Some(command) => Ok(v1::ChangesRequest { command: Some(command) }),
        })).boxed()
    }

    async fn scan_changes(&self, request: Request<v1::ChangesScan>, peer: bool) -> Result<Response<Replies<Delivery>>, Status> {
        let mut answer = self.statements()?.changes(request).await?;
        let witness = if peer {
            let witness = relay_witness(answer.metadata());
            answer.metadata_mut().remove(DELEGATION_HEADER);
            witness
        } else { None };
        Ok(answer.map(|frames| frames.map_ok(move |reply| Delivery::changes(reply, witness.clone())).boxed()))
    }

    async fn open_changes(
        &self, admitted: Admitted, metadata: MetadataMap, first: rtdb_adapter_api::v1::ChangesRequest,
        commands: Replies<rtdb_adapter_api::v1::ChangesRequest>, deadline: Option<Tick>,
    ) -> Result<Response<Replies<Delivery>>, Status> {
        use rtdb_adapter_api::v1::changes_request::Command;
        let Some(Command::Open(open)) = first.command.as_ref() else {
            return Err(invalid_request_status("A change feed is opened by its first command"));
        };
        if let Some(proto::changes_open::Until::Sealed(range)) = &open.until {
            return Ok(Response::new(self.sealed_feed(admitted, open.clone(), range.clone(), deadline)?));
        }
        crate::protocol::change_feed::require_every_row(&admitted.principal().reader_scope(&open.database))
            .map_err(|reason| owner_feed_refusal(reason, "Changes requires unrestricted row visibility"))?;
        let _charged = charge(admitted.memory(), first.encoded_len(), 32)?;
        let open = DecodedChangesOpen::try_from(open)?;
        self.route_live_changes(admitted, metadata, first, open, commands, deadline).await
    }

    async fn route_live_changes(
        &self, admitted: Admitted, metadata: MetadataMap, first: rtdb_adapter_api::v1::ChangesRequest, open: DecodedChangesOpen,
        commands: Replies<rtdb_adapter_api::v1::ChangesRequest>, deadline: Option<Tick>,
    ) -> Result<Response<Replies<Delivery>>, Status> {
        let origin = admitted.origin();
        if let Some(scope) = &open.owner_scope {
            let routes = self.owner_routes()?;
            let authorized_pool = service_step::owner_pool(origin.authorized_pool.as_ref().map(|pool| pool.as_str()), routes.ingress.pool());
            let owner = OwnerFeedOpen {
                database: open.database, name: Some(&open.name), after: open.starting.position,
                scope: scope.clone(),
            };
            let port = run(&admitted, OwnerFeedPort::open(Arc::clone(&routes.heads), owner, authorized_pool,
                Arc::clone(admitted.principal())), RefusalEffect::NotApplied).await?
                .map_err(|reason| owner_feed_refusal(reason, "Changes owner scope refused"))?;
            let replies = self.finish_owner_scoped_changes(admitted, open, port, commands, deadline)?;
            return Ok(Response::new(replies));
        }
        let (call, held) = match self.at_writer(&admitted, &open.name, None).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => return self.relay_changes(admitted, peer, metadata, first, commands, deadline).await,
        };
        self.serve_writer_changes(admitted, call, held, open, commands, deadline).await
    }

    fn owner_routes(&self) -> Result<&PoolData, Status> {
        match &self.0.routes {
            DataRoutes::Pool(routes) => Ok(routes),
            DataRoutes::Catalog => Err(forbidden_status("An owner-scoped feed requires a data pool")),
        }
    }

    fn finish_owner_scoped_changes(
        &self, admitted: Admitted, open: DecodedChangesOpen, port: OwnerFeedPort,
        commands: Replies<rtdb_adapter_api::v1::ChangesRequest>, deadline: Option<Tick>,
    ) -> Result<Replies<Delivery>, Status> {
        let commands = commands.map(|command| command.map_err(|error| status_from_external(error, RefusalEffect::NotApplied)));
        let memory = crate::protocol::change_feed::change_feed_memory(admitted.memory());
        let witness = self.feed_witness(&admitted, || self.0.catalog.serving_database(open.database.0)
            .map(|attachment| Arc::new(attachment) as Arc<dyn Serves>))?;
        let replies = released_feed(verbs::change_feed(open.database, open, Arc::new(port), commands, memory),
            witness);
        let replies = self.charged_feed(admitted, deadline, replies, (), |_| Ok(()));
        Ok(replies)
    }

    #[allow(clippy::too_many_arguments)]
    async fn serve_writer_changes(
        &self, admitted: Admitted, call: ReadCall, held: Held, open: DecodedChangesOpen,
        commands: Replies<rtdb_adapter_api::v1::ChangesRequest>, deadline: Option<Tick>,
    ) -> Result<Response<Replies<Delivery>>, Status> {
        let floors = match &self.0.routes {
            DataRoutes::Pool(routes) => Some((Arc::clone(&routes.heads), to_wire(open.database))),
            DataRoutes::Catalog => None,
        };
        let port = FeedPort::new(call, floors);
        let bound = port.database_id();
        let reading = port.database().clone();
        let commands = commands.map(|command| command.map_err(|error| status_from_external(error, RefusalEffect::NotApplied)));
        let memory = crate::protocol::change_feed::change_feed_memory(admitted.memory());
        let witness = self.feed_witness(&admitted, || Some(Arc::new(reading.clone()) as Arc<dyn Serves>))?;
        let replies = released_feed(verbs::change_feed(bound, open, Arc::new(port), commands, memory),
            witness);
        let service = self.clone();
        let replies = self.charged_feed(admitted, deadline, replies, held, move |admitted| service.check_feed(admitted, &reading));
        Ok(Response::new(replies))
    }

    fn charged_feed<G: Send + 'static>(
        &self, admitted: Admitted, deadline: Option<Tick>, mut replies: Replies<Delivery>, guard: G,
        check: impl Fn(&Admitted) -> Result<(), Status> + Send + 'static,
    ) -> Replies<Delivery> {
        let monotonic = Arc::clone(&self.0.monotonic);
        Box::pin(async_stream::try_stream! {
            let _guard = guard;
            while let Some(reply) = next_until(&admitted, monotonic.as_ref(), deadline, &mut replies, RefusalEffect::NotApplied).await? {
                let _charged = charge(admitted.memory(), reply.encoded_len(), 1)?;
                check(&admitted)?;
                yield reply;
            }
        })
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
        &self, admitted: Admitted, peer: CellChannel, metadata: MetadataMap, first: rtdb_adapter_api::v1::ChangesRequest,
        commands: Replies<rtdb_adapter_api::v1::ChangesRequest>, deadline: Option<Tick>,
    ) -> Result<Response<Replies<Delivery>>, Status> {
        let session = peer.relay_member(self.ingress().ok_or_else(relay_read_deadline)?.pool()).map_err(pre)?;
        let channel = relay_channel(peer).await?;
        let effect = RefusalEffect::NotApplied;
        let (rest, failed) = forwarded_commands(commands);
        let forwarded = futures::stream::once(std::future::ready(first)).chain(rest);
        let mut request = relayed_with_deadline(&metadata, forwarded, self.0.monotonic.as_ref(), deadline, RefusalEffect::NotApplied)?;
        request.metadata_mut().insert(DELEGATION_HEADER, tonic::metadata::MetadataValue::from_static("forward"));
        let anchor = RelayAnchor::sample(&self.0.monotonic);
        let replies = relayed_reply(run_until(&admitted, self.0.monotonic.as_ref(), deadline, peer_changes(channel, request), effect).await, effect)?.into_inner();
        let routed = admitted.routed_delivery();
        let monotonic = Arc::clone(&self.0.monotonic);
        let replies = Self::peer_frames(admitted, monotonic, deadline, replies, failed);
        let released = relayed_feed(replies, session, anchor,
            Arc::clone(&self.0.monotonic), routed);
        Ok(Response::new(released))
    }

    fn peer_frames(
        admitted: Admitted, monotonic: Arc<dyn Monotonic>, deadline: Option<Tick>, mut replies: Streaming<Delivery>,
        mut failed: tokio::sync::oneshot::Receiver<Status>,
    ) -> Replies<Delivery> {
        Box::pin(async_stream::try_stream! {
            while let Some(reply) = next_until(&admitted, monotonic.as_ref(), deadline, &mut replies, RefusalEffect::NotApplied).await? {
                yield reply;
            }
            Self::forwarding_result(&mut failed)?;
        })
    }

    fn forwarding_result(failed: &mut tokio::sync::oneshot::Receiver<Status>) -> Result<(), Status> {
        if let Ok(error) = failed.try_recv() {
            return Err(status_from_external(error, RefusalEffect::NotApplied));
        }
        Ok(())
    }

    /// Relays a read and checks its serving peer's witness before forwarding pages.
    #[allow(clippy::too_many_arguments)]
    async fn relay_read(
        &self, admitted: Admitted, peer: CellChannel, metadata: MetadataMap,
        body: v1::QueryRequest, asked: ReadCut, index: Option<CertifiedCut>, report: ReadReport, deadline: Option<Tick>,
    ) -> Result<Response<Replies<v1::QueryFrame>>, Status> {
        let session = peer.read_relay(self.ingress().ok_or_else(relay_read_deadline)?.pool()).map_err(pre)?;
        let mut client = relay_to_peer(peer).await?;
        let certified = index.as_ref().map(|index| index.basis);
        let mut request = relayed_with_deadline(&metadata, body, self.0.monotonic.as_ref(), deadline, RefusalEffect::NotApplied)?;
        Self::attach_index(&mut request, index);
        request.metadata_mut().insert(DELEGATION_HEADER, tonic::metadata::MetadataValue::from_static("forward"));
        let anchor = RelayAnchor::sample(&self.0.monotonic);
        let replies = run_until(&admitted, self.0.monotonic.as_ref(), deadline, client.read(request), RefusalEffect::NotApplied).await?
            .map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?;
        let wire_witness = if replies.metadata().contains_key(DELEGATION_HEADER) {
            let witness = relay_witness(replies.metadata()).ok_or_else(relay_read_deadline)?;
            Some(check_relay(&session, witness, &anchor, &self.0.monotonic).ok_or_else(relay_read_deadline)?)
        } else {
            None
        };
        self.relay_read_response(admitted, replies.into_inner(), asked, certified, report, deadline, wire_witness)
    }

    fn attach_index(request: &mut Request<v1::QueryRequest>, index: Option<CertifiedCut>) {
        if let Some(CertifiedCut { basis, signed_cut }) = index {
            request.metadata_mut().insert_bin(READ_INDEX_HEADER, tonic::metadata::MetadataValue::from_bytes(&basis.to_bytes()));
            if let Some(signed) = signed_cut {
                request.metadata_mut().insert_bin(READ_INDEX_SIGNED_CUT_HEADER, crate::protocol::decode::data::with_scratch(|bytes| {
                    signed.encode_raw(bytes);
                    tonic::metadata::MetadataValue::from_bytes(bytes)
                }));
            }
        }
    }

    fn check_relayed_reply(
        reply: &v1::QueryFrame, asked: ReadCut, certified: Option<Cut>, _report: &ReadReport,
    ) -> Result<(), Status> {
        match &reply.outcome {
            Some(v1::query_frame::Outcome::Page(page)) => {
                check_relayed_page(asked, certified.as_ref(), page.cut.as_ref(), verbs::data::page_cut(page)?)?;
            }
            Some(v1::query_frame::Outcome::Refusal(_)) => {}
            Some(v1::query_frame::Outcome::Lookup(_) | v1::query_frame::Outcome::ArrowIpc(_) | v1::query_frame::Outcome::Trailer(_)) | None => Err(internal_status("Expected a page or refusal", RefusalEffect::NotApplied))?,
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn relay_read_response(
        &self, admitted: Admitted, replies: Streaming<v1::QueryFrame>, asked: ReadCut,
        certified: Option<Cut>, report: ReadReport, deadline: Option<Tick>, wire_witness: Option<RelayWitness>,
    ) -> Result<Response<Replies<v1::QueryFrame>>, Status> {
        let fenced = wire_witness.is_some();
        let routed = admitted.routed_delivery();
        let monotonic = Arc::clone(&self.0.monotonic);
        let replies = Self::relay_frames(admitted, monotonic, replies, asked, certified, report, deadline, fenced);
        Self::relay_response(replies, service_step::stream_witness(routed, wire_witness))
    }

    fn relay_frames(
        admitted: Admitted, monotonic: Arc<dyn Monotonic>, mut replies: Streaming<v1::QueryFrame>, asked: ReadCut,
        certified: Option<Cut>, report: ReadReport, deadline: Option<Tick>, fenced: bool,
    ) -> Replies<v1::QueryFrame> {
        Box::pin(async_stream::try_stream! {
            while let Some(reply) = next_until(&admitted, monotonic.as_ref(), deadline, &mut replies, RefusalEffect::NotApplied).await? {
                Self::check_relayed_reply(&reply, asked, certified, &report)?;
                call_step::relay_release(fenced, read_reply_kind(&reply)).map_err(|()| relay_read_deadline())?;
                yield reply;
            }
        })
    }

    fn relay_response(replies: Replies<v1::QueryFrame>, witness: Option<RelayWitness>) -> Result<Response<Replies<v1::QueryFrame>>, Status> {
        let mut response = Response::new(replies);
        if let Some(witness) = witness {
            set_relay_witness(response.metadata_mut(), &witness)?;
        }
        Ok(response)
    }

    async fn erase_status(&self, request: Request<proto::EraseStatusRequest>) -> Result<Response<proto::EraseStatusReply>, Status> {
        let request = self.unary_request(request, UnaryBudget::Message(32))?;
        let body = &request.body;
        request.admitted.principal().require_erasure(&body.database).map_err(pre)?;
        let decoded = DecodedEraseStatus::try_from(body)?;
        let route = WriterRoute {
            verb: WriterVerb::EraseStatus { at_epoch: false },
            name: body.database.clone(), epoch: None,
        };
        self.unary_writer_write(
            request, route,
            move |call, _, _, _| async move {
                let bound = call.database_id();
                verbs::erase_status(bound, decoded, |request| call.erase_status(request)).await
            },
            |mut client, request| async move { client.read_lookup(request).await },
        ).await
    }

    /// A control account or an assigned custodian asks the serving writer.
    /// A relay repeats this check, and binding checks the exact database birth.
    pub(crate) async fn advance_retention_floor(&self, request: Request<proto::AdvanceRetentionFloorRequest>) -> Result<Response<proto::AdvanceRetentionFloorReply>, WriteStatus> {
        let before = |status| WriteStatus::before(Verb::AdvanceRetentionFloor, status);
        let request = self.unary_request(request, UnaryBudget::Message(32)).map_err(before)?;
        let body = &request.body;
        self.admit_floor(&request.admitted, body).map_err(before)?;
        let route = WriterRoute { verb: WriterVerb::AdvanceRetentionFloor, name: body.database.clone(), epoch: None };
        self.unary_write(
            request, route,
            move |call, body, _, _| async move {
                let bound = call.database_id();
                let request = DecodedRaiseFloor::try_from(&body).map_err(before)?;
                verbs::raise_floor(bound, request, |requested| call.raise_floor(requested)).await
                    .map_err(|status| WriteStatus::of_handler(Verb::AdvanceRetentionFloor, status))
            },
            |client, request| async move { client.into_admin().advance_retention_floor(request).await },
        ).await
    }

    fn admit_floor(&self, admitted: &Admitted, body: &proto::AdvanceRetentionFloorRequest) -> Result<(), Status> {
        let principal = admitted.principal();
        let grant = principal.role_session().map(|capability| {
            let decoded = DecodedRaiseFloor::try_from(body)?;
            capability.admits_floor_request(decoded.database.0, self.0.wall.now()).map_err(pre)
        }).transpose()?;
        if !service_step::floor_authority(grant, principal.proved_account().is_some()) {
            let message = match grant {
                Some(_) => "History floor authority requires a grant for this database",
                None => "History floor authority requires a proved account",
            };
            return Err(forbidden_status(message));
        }
        if grant.is_none() { principal.authorize_control(&body.database).map_err(pre)?; }
        Ok(())
    }

    async fn batch(
        &self, admitted: Admitted, deadline: Option<Tick>, request: Request<v1::TransactRequest>,
    ) -> Result<Result<Response<v1::Receipt>, WriteStatus>, Status> {
        if rtdb_buggify::buggify!("adapter_server.data.yield_before_submit", 100_000) {
            rtdb_effects::yield_now().await;
        }
        let (metadata, _, first) = request.into_parts();
        let asked = rtdb_adapter_api::v1::transact_request::Bound::told(first.bound.as_ref()).map_err(rtdb_adapter_api::status::field_refused)?;
        let (name, writer_epoch) = (first.database.clone(), asked.copied());
        let first_wire_bytes = first.encoded_len();
        let _first_charge = charge(admitted.memory(), first_wire_bytes, 32)?;
        let first_decoded = DecodedSubmit::decode(&first, first_wire_bytes, admitted.memory())?;
        let opens = self.batch_rights(&admitted, &name, &first_decoded)?;
        let (call, held) = match self.writer(&admitted, &name, writer_epoch, opens).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = relay_to_peer(peer).await?;
                let forwarded = relayed_with_deadline(&metadata, first, self.0.monotonic.as_ref(), deadline, RefusalEffect::NotApplied)?;
                let effect = relay_effect(Verb::Transact);
                let reply = run_until(&admitted, self.0.monotonic.as_ref(), deadline, client.transact(forwarded), effect).await;
                return Ok(relayed_reply(reply, effect).map_err(WriteStatus::unsettled));
            }
        };
        let _held = held;
        self.local_batch(&admitted, call, first_decoded, deadline).await
    }

    fn batch_rights(&self, admitted: &Admitted, name: &str, first_decoded: &DecodedSubmit) -> Result<WriterVerb, Status> {
        let rights = first_decoded.required_rights();
        if rights.contains(Right::Erase) {
            admitted.principal().require_erasure(name).map_err(pre)?;
        }
        let opens = WriterVerb::Submit { writes: rights.contains(Right::Write) };
        for right in rights.iter() {
            self.admit(admitted, name, right)?;
        }
        Ok(opens)
    }

    async fn local_batch(
        &self, admitted: &Admitted, mut call: WriteCall, first_decoded: DecodedSubmit, deadline: Option<Tick>,
    ) -> Result<Result<Response<v1::Receipt>, WriteStatus>, Status> {
        let binding = run(admitted, call.bind_submit_writer(), relay_effect(Verb::Transact)).await?.map_err(pre)?;
        let database = Arc::clone(call.database());
        let session = verbs::SubmitSession::new(binding);
        let (decided, mut progress) = tokio::sync::oneshot::channel();
        let submitted = session.submit(first_decoded, |writer, order| {
            call.submit(writer, order, Box::new(move |place| drop(decided.send(place))))
        });
        let result = run_until(admitted, self.0.monotonic.as_ref(), deadline, submitted, relay_effect(Verb::Transact)).await;
        let submitted = match result.and_then(|answer| answer) {
            Ok(answer) => answer,
            Err(status) => return Ok(Err(WriteStatus::unsettled(status))),
        };
        if let Err(status) = self.check_handed(admitted, &database).await { return Ok(Err(status)); }
        let (mut receipt, publication) = service_w50_step::receipt_parts(submitted.reply, progress.try_recv());
        let publication = publication.map(|decided| proto::Decided {
            position: decided.position,
            generation: Some(rtdb_adapter_api::typed::speculative_generation_to_wire(decided.generation)),
        });
        receipt.publication = publication;
        Ok(Ok(Response::new(receipt)))
    }

    async fn history_pin(&self, request: UnaryRequest<proto::HistoryPinOrder>) -> Result<Response<proto::HistoryPinReceipt>, WriteStatus> {
        let route = WriterRoute { verb: WriterVerb::Submit { writes: true }, name: request.body.database.clone(), epoch: None };
        self.unary_write(
            request, route,
            |call, order, _, _| async move {
                call.history_pin(order).await.map_err(|refused| {
                    let refusal = proto::Refusal::for_write(Verb::Transact, refused);
                    WriteStatus::refused(status_from_refusal(refusal, "The writer refused the history pin"))
                })
            },
            |mut client, request| async move { client.history_pin(request).await },
        ).await
    }

    async fn transact(&self, request: Request<v1::TransactRequest>) -> Result<Response<v1::Receipt>, Status> {
        use v1::TransactionProgram;
        let program = request.get_ref().program().ok_or_else(|| {
            WriteStatus::unappended(invalid_request_status("Missing or mixed transaction")).into_status()
        })?;
        let (admitted, controls) = self.admit_program(&request, Verb::Transact)
            .map_err(|error| WriteStatus::unappended(error).into_status())?;
        match program {
            TransactionProgram::Structured => self.batch(admitted, controls.deadline, request).await
                .map_err(WriteStatus::unappended).and_then(|result| result).map_err(WriteStatus::into_status),
            TransactionProgram::HistoryPin => {
                let (metadata, _, body) = request.into_parts();
                let body = body.history_pin.ok_or_else(|| invalid_request_status("Missing history pin"))?;
                let held = charge(admitted.memory(), body.encoded_len(), 32)
                    .map_err(|status| WriteStatus::before(Verb::Transact, status))?;
                let reply = self.history_pin(UnaryRequest { admitted, metadata, body, controls, _charge: Some(held) }).await?;
                Ok(reply.map(|pin| v1::Receipt {
                    outcome: Some(v1::receipt::Outcome::HistoryPin(pin)), ..Default::default()
                }))
            }
            TransactionProgram::Statement => self.statements()?.transact(request).await,
        }
    }

    async fn tx_status(&self, request: Request<v1::TxStatusRequest>) -> Result<Response<v1::Receipt>, Status> {
        self.admit_program(&request, Verb::TxStatus)
            .map_err(|error| WriteStatus::before(Verb::TxStatus, error).into_status())?;
        self.statements()?.tx_status(request).await
    }

    async fn retained_floor(&self, request: Request<proto::RetainedFloorRequest>) -> Result<Response<proto::RetainedFloorReply>, Status> {
        let request = self.unary_request(request, UnaryBudget::Uncharged)?;
        self.released_directory(Verb::Query, request, |heads, body| async move {
            verbs::retained_floor(&heads, body).await
        }).await
    }

    async fn capabilities(&self, request: Request<v1::CapabilitiesRequest>) -> Result<Response<v1::Capabilities>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let _controls = self.admit_controls(&admitted, request.metadata(), false)?;
        let mut offered = advertised_capabilities(self.supports_owner_feeds());
        if let Some(statements) = &self.1 { statements.advertise(&mut offered); }
        Ok(Response::new(offered))
    }
}

/// The answer to a path this service does not serve.
fn unimplemented() -> http::Response<Body> {
    crate::protocol::status::unsupported_status("rtdb.v1.Rtdb", "Unknown rtdb.v1.Rtdb method").into_http()
}

fn placed_to_read_placed(placed: Placed<ReadCall>) -> ReadPlaced {
    match placed {
        Placed::Here(call, held) => ReadPlaced::Here(call, held),
        Placed::Peer(peer) => ReadPlaced::Peer(peer, None),
    }
}

rtdb_adapter_server::http_service!(RtdbService);

impl RtdbService {
    fn dispatch(&self, request: http::Request<Body>) -> rtdb_adapter_server::dispatch::HttpReply {
        let service = self.clone();
        match request.uri().path() {
            rtdb_paths::QUERY => streaming_route!(
                server_streaming, request, move |request: Request<v1::QueryRequest>| async move { service.query(request).await },
                read_codec(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES)
            ),
            rtdb_paths::CHANGES => streaming_route!(
                streaming, request, move |request: Request<Streaming<v1::ChangesRequest>>| async move { service.changes(request).await },
                feed_codec::Server::new(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES)
            ),
            _ => self.dispatch_unary(request),
        }
    }

    fn dispatch_unary(&self, request: http::Request<Body>) -> rtdb_adapter_server::dispatch::HttpReply {
        let service = self.clone();
        match request.uri().path() {
            rtdb_paths::TRANSACT => unary_route!(service, request, transact, v1::TransactRequest, v1::Receipt, keyed_codec()),
            rtdb_paths::TX_STATUS => unary_route!(service, request, tx_status, v1::TxStatusRequest, v1::Receipt, keyed_codec()),
            rtdb_paths::CAPABILITIES => unary_route!(service, request, capabilities, v1::CapabilitiesRequest, v1::Capabilities, checked_codec()),
            _ => Box::pin(async move { Ok(unimplemented()) }),
        }
    }
}

#[cfg(test)]
mod place_read_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::status::unmet_requirement_status;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_wire::grpc::TIMEOUT_HEADER;

    #[test]
    fn only_a_bare_head_read_opens_the_clock_window() {
        use service_step::is_opening_head_read;
        assert!(is_opening_head_read(true, true, false));
        assert!(!is_opening_head_read(true, true, true));
        assert!(!is_opening_head_read(false, true, false));
        assert!(!is_opening_head_read(true, false, false));
    }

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
        use rtdb_adapter_api::v1::changes_frame::Outcome;

        for outcome in [
            Outcome::FloorsAdvanced(proto::RestorableFloorsAdvanced {
                at: 7, proof: bytes::Bytes::new(), interests: vec![1],
            }),
            Outcome::RetainedFloorAdvanced(proto::RetainedFloorAdvanced {
                at: 7, retained: Some(proto::RetainedFloor::default()), interests: vec![1],
            }),
        ] {
            let frame = FeedFrame::Control(rtdb_adapter_api::v1::ChangesFrame {
                database_id: to_wire(DatabaseId([4; 16])), outcome: Some(outcome),
            });
            let feed = futures::stream::iter([Ok(frame)]).boxed();
            let mut replies = released_feed(feed, FeedWitness::Unrouted);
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
        use rtdb_identity::{NodeIdentity, PeerPolicy, UrnSubjectCodec, Usage, local::LocalAuthority, network_caps::CellAdmission};
        use rtdb_identity_records::{NodeSubject, PoolAddress};
        use rtdb_net::{Acceptance, NetAddress, NetStream};

        let wall = rtdb_effects::system::wall();
        let authority = LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), Arc::clone(&wall), Duration::from_secs(120), UrnSubjectCodec::rtdb()).unwrap();
        let now = wall.now().to_system_time().unwrap();
        let pool = PoolAddress::new("cell", "pool").unwrap();
        let node = |n| authority.caller(NodeSubject::member(NodeId::new(uuid::Uuid::from_u128(n)).unwrap(), pool.clone()));
        let local = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &node(1), authority.trust(), now).await.unwrap();
        let remote = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &node(2), authority.trust(), now).await.unwrap();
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
        let peer = relay_session().await;
        let monotonic = rtdb_effects::system::monotonic();
        let anchor = RelayAnchor::sample(&monotonic);
        let witness = |deadline_us| RelayWitness { floor_us: 0, ceiling_us: 0, deadline_us };
        let mint = |deadline_us| check_relay(&peer, witness(deadline_us), &anchor, &monotonic);
        assert!(mint(0).is_none(), "a deadline at the floor is past");
        let late = RelayWitness { floor_us: 40_000_000, ceiling_us: 41_000_000, deadline_us: 35_000_000 };
        assert!(check_relay(&peer, late, &anchor, &monotonic).is_none());
        assert!(mint(5_000_000).is_some());
        let unbounded = RelayWitness { floor_us: 0, ceiling_us: i64::MAX, deadline_us: i64::MAX };
        assert!(check_relay(&peer, unbounded, &anchor, &monotonic).is_none());

        let not_after = peer.answer().credential_fence_us();
        let expired = RelayWitness { floor_us: not_after - 1, ceiling_us: not_after, deadline_us: i64::MAX };
        assert!(check_relay(&peer, expired, &anchor, &monotonic).is_none(),
            "a certificate whose end the carried witness does not place in the future releases nothing");
    }

    #[tokio::test]
    async fn relayed_frames_require_the_origin_witness_and_forward_it_unchanged() {
        let session = relay_session().await;
        let open = RelayWitness { floor_us: 0, ceiling_us: 0, deadline_us: i64::MAX };
        let past = RelayWitness { floor_us: 10, ceiling_us: 10, deadline_us: 5 };
        let frame = |witness| Ok::<_, Status>(Delivery::changes(rtdb_adapter_api::v1::ChangesFrame {
                outcome: Some(rtdb_adapter_api::v1::changes_frame::Outcome::Page(Default::default())),
                ..Default::default()
            }, witness));
        let monotonic = rtdb_effects::system::monotonic();
        let feed = |frames, routed| relayed_feed(futures::stream::iter(frames).boxed(), session.clone(),
            RelayAnchor::sample(&monotonic), Arc::clone(&monotonic), routed);
        for bad in [None, Some(past)] {
            let mut replies = feed(vec![frame(Some(open)), frame(bad), frame(Some(open))], false);
            assert_eq!(replies.next().await.unwrap().unwrap().witness, None);
            assert!(replies.next().await.unwrap().is_err());
            assert!(replies.next().await.is_none());
        }
        let mut routed = feed(vec![frame(Some(open))], true);
        assert_eq!(routed.next().await.unwrap().unwrap().witness, Some(open));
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
        headers.append(DELEGATION_HEADER, "123".parse().unwrap());
        assert!(relay_witness(&headers).is_none());
        let mut headers = MetadataMap::new();
        headers.append(DELEGATION_HEADER, "-1/2/30".parse().unwrap());
        assert_eq!(relay_witness(&headers), Some(RelayWitness { floor_us: -1, ceiling_us: 2, deadline_us: 30 }));
        headers.append(DELEGATION_HEADER, "1/2/30".parse().unwrap());
        assert!(relay_witness(&headers).is_none());
        let mut headers = MetadataMap::new();
        set_relay_witness(&mut headers, &RelayWitness { floor_us: 1, ceiling_us: 2, deadline_us: 3 }).unwrap();
        assert_eq!(relay_witness(&headers), Some(RelayWitness { floor_us: 1, ceiling_us: 2, deadline_us: 3 }));
    }

    #[test]
    fn read_only_relays_stamp_not_applied_on_bare_peer_errors() {
        for verb in [
            Verb::Changes,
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
        let error = relayed_reply::<()>(Ok(Err(peer)), relay_effect(Verb::Transact)).unwrap_err();
        let refusal = crate::protocol::status::decode_status_refusal(&error).unwrap();
        assert_eq!(refusal.effect(), proto::refusal::Effect::MayHaveApplied);
        assert!(!refusal.appended_nothing);
    }

    #[test]
    fn a_relay_forwards_the_peers_claim_that_it_appended_nothing() {
        let peer = crate::protocol::status::unappended_write_status(unavailable_status("refused before delivery", RefusalEffect::NotApplied));
        let error = relayed_reply::<()>(Ok(Err(peer)), relay_effect(Verb::Transact)).unwrap_err();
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
        let mut plain = v1::QueryRequest { identity: Some(v1::query_request::Identity::ByName(proto::Empty {})), database: "orders".into(), ..Default::default() };
        let mut profiled = v1::QueryRequest { report_work: true, ..plain.clone() };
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
        metadata.append(REQUIRE_HEADER, "typed.describe, typed.stage-lease, typed.speculative-read, typed.table-versions".parse().unwrap());
        metadata.append(REQUIRE_HEADER, OWNER_RELAY_FEATURE.parse().unwrap());
        require_features(&metadata, true).unwrap();
        metadata.append(REQUIRE_HEADER, "typed.total-frame, typed.future".parse().unwrap());

        let forwarded = relayed(&metadata, ());
        let error = require_features(forwarded.metadata(), true).unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        let wire = error.metadata().get_bin("rtdb-error-bin").unwrap().to_bytes().unwrap();
        let detail = rtdb_wire::error::v1::Error::decode(wire).unwrap();
        assert_eq!(detail.feature.as_deref(), Some("typed.future"));
        let refusal = crate::protocol::status::decode_status_refusal(&error).unwrap();
        assert!(matches!(&refusal.reason(), Some(Reason::Unsupported(feature)) if feature.feature == "typed.future"));
        assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
    }

    #[test]
    fn a_relayed_call_carries_every_requirement_and_the_receiver_judges_each() {
        let mut metadata = MetadataMap::new();
        metadata.append(REQUIRE_HEADER, "typed.describe".parse().unwrap());
        require_features(relayed(&metadata, ()).metadata(), false).unwrap();

        // A build is no feature, so a caller cannot be held to one.
        metadata.append(REQUIRE_HEADER, format!("admission.served-revision={}", "a".repeat(40)).parse().unwrap());
        metadata.append(REQUIRE_HEADER, "typed.future".parse().unwrap());
        let forwarded = relayed(&metadata, ());
        assert_eq!(forwarded.metadata().get_all(REQUIRE_HEADER).iter().count(), 3);
        let error = require_features(forwarded.metadata(), false).unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    }

    #[test]
    fn an_unmet_requirement_leaves_an_earlier_keyed_write_unsettled() {
        let error = unmet_requirement_status("typed.future", "A required Data feature is unavailable".into());
        let expected = crate::protocol::status::decode_status_refusal(&error).unwrap().reason();
        let code = error.code();
        let feature = |error: &Status| {
            let wire = error.metadata().get_bin("rtdb-error-bin").unwrap().to_bytes().unwrap();
            rtdb_wire::error::v1::Error::decode(wire).unwrap().feature
        };
        let named = feature(&error);
        let unsettled = crate::protocol::status::unsettled_write_status(error);
        let refusal = crate::protocol::status::decode_status_refusal(&unsettled).unwrap();
        assert_eq!(unsettled.code(), code);
        assert_eq!(refusal.reason(), expected);
        assert_eq!(refusal.effect(), proto::refusal::Effect::MayHaveApplied);
        assert_eq!(feature(&unsettled), named);
        assert_eq!(
            rtdb_wire::grpc::decode_status_anomaly(&unsettled).unwrap().effect(),
            rtdb_value::error::OutcomeEffect::MayHaveApplied,
        );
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
                .unwrap().reason();
            for (path, expected) in [
                (rtdb_paths::TRANSACT, proto::refusal::Effect::MayHaveApplied),
                (rtdb_paths::QUERY, proto::refusal::Effect::NotApplied),
            ] {
                let refused = RtdbService::refusal(path, error.clone());
                assert_eq!(refused.code(), error.code(), "{path}");
                let refusal = crate::protocol::status::decode_status_refusal(&refused).unwrap();
                assert_eq!(refusal.effect(), expected, "{path}");
                assert_eq!(refusal.reason(), reason, "{path}");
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
        let request = v1::QueryRequest { identity: Some(v1::query_request::Identity::ByName(proto::Empty {})), ..Default::default() };
        assert_eq!(peer_read_index(false, &metadata, &DecodedRead::try_from(&request).unwrap()).unwrap(), None);
        metadata.insert_bin(READ_INDEX_HEADER, value.clone());
        assert!(peer_read_index(false, &metadata, &DecodedRead::try_from(&request).unwrap()).is_err());
        assert_eq!(peer_read_index(true, &metadata, &DecodedRead::try_from(&request).unwrap()).unwrap(), Some(CertifiedCut { basis, signed_cut: None }));
        let replaced = v1::QueryRequest { identity: Some(v1::query_request::Identity::DatabaseId(to_wire(DatabaseId([3; 16])))), ..Default::default() };
        assert!(peer_read_index(true, &metadata, &DecodedRead::try_from(&replaced).unwrap()).is_err());
        let pinned = v1::QueryRequest {
            identity: Some(v1::query_request::Identity::DatabaseId(to_wire(DatabaseId([2; 16])))),
            selector: ReadAt::Exact(43).to_wire(),
            ..Default::default()
        };
        assert!(peer_read_index(true, &metadata, &DecodedRead::try_from(&pinned).unwrap()).is_err());
        let scoped = v1::QueryRequest { writer_epoch: Some(7), ..pinned };
        assert!(peer_read_index(true, &metadata, &DecodedRead::try_from(&scoped).unwrap()).is_err());
        let historical = v1::QueryRequest { selector: ReadAt::Exact(40).to_wire(), ..scoped };
        let decoded = DecodedRead::try_from(&historical).unwrap();
        assert_eq!(peer_read_index(true, &metadata, &decoded).unwrap().unwrap().basis, Cut::new([2; 16], 40));
        let foreign = v1::QueryRequest { identity: Some(v1::query_request::Identity::DatabaseId(to_wire(DatabaseId([3; 16])))), ..historical };
        assert!(peer_read_index(true, &metadata, &DecodedRead::try_from(&foreign).unwrap()).is_err());
        let speculative = v1::QueryRequest {
            identity: Some(v1::query_request::Identity::DatabaseId(to_wire(DatabaseId([2; 16])))),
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
        let request = v1::QueryRequest { signed_cut: Some(Default::default()), ..request };
        assert_eq!(peer_read_index(true, &metadata, &DecodedRead::try_from(&request).unwrap()).unwrap(), Some(CertifiedCut { basis, signed_cut: Some(signed) }));
        metadata.append_bin(READ_INDEX_HEADER, value);
        assert!(peer_read_index(true, &metadata, &DecodedRead::try_from(&request).unwrap()).is_err());
    }

    #[test]
    fn lookup_rows_identify_their_database_and_mark_system_reads() {
        use proto::lookup_rows::Rows;
        let id = to_wire(rtdb_storage_encoding::coord::DatabaseId([7; 16]));
        for (rows, marked) in [
            (Rows::Indexed(proto::CertifiedIndex { database_id: id.clone(), ..Default::default() }), false),
            (Rows::ErasureStatus(proto::EraseStatusReply { database_id: id.clone(), ..Default::default() }), true),
            (Rows::RetainedFloor(proto::RetainedFloorReply { database_id: id.clone(), ..Default::default() }), true),
        ] {
            let result = RtdbService::lookup_result(&rows);
            assert_eq!(service_w45_step::operational(&result), marked);
            assert_eq!(service_w45_step::database_id(result), id);
        }
    }

    #[tokio::test]
    async fn a_lookup_rejects_mixed_constraints_and_mismatched_table_keys() {
        use proto::system_query::Keys;
        use v1::query_request::Lookup;
        let service = RtdbService::new(
            Arc::new(NoDatabases), rtdb_effects::system::monotonic(), rtdb_effects::system::wall(),
            DataRoutes::Catalog, None, Duration::from_secs(300),
        );
        let mixed = v1::QueryRequest {
            lookup: Some(Lookup::Indexed(Default::default())), report_work: true, ..Default::default()
        };
        let wrong_table = v1::QueryRequest {
            lookup: Some(Lookup::System(proto::SystemQuery {
                table: "rtdb.sys.erasure_status".into(),
                keys: Some(Keys::RetainedFloor(Default::default())),
            })),
            ..Default::default()
        };
        for request in [mixed, wrong_table] {
            let error = service.query(Request::new(request)).await.err().unwrap();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
        }
    }

    #[test]
    fn read_and_writer_calls_can_be_relayed() {
        for path in [
            rtdb_paths::TRANSACT,
        ] {
            assert_eq!(RtdbService::route(path), Some(Route::Writer), "{path}");
        }
        for path in [
            rtdb_paths::CAPABILITIES,
        ] {
            assert_eq!(RtdbService::route(path), Some(Route::Ordinary), "{path}");
        }
        assert_eq!(RtdbService::route(rtdb_paths::CHANGES), Some(Route::OwnerChanges));
        assert_eq!(RtdbService::route(rtdb_paths::QUERY), Some(Route::Read));
        assert_eq!(RtdbService::route("/rtdb.v1.Rtdb/NoSuchMethod"), None);
        assert_eq!(RtdbService::route("/rtdb.admin.v1.Admin/DatabaseStatus"), None);
    }

    #[test]
    fn an_origin_via_another_pool_admits_only_owner_scoped_changes() {
        for path in [rtdb_paths::QUERY, rtdb_paths::TRANSACT, "/rtdb.admin.v1.Admin/Watch"] {
            assert!(!matches!(RtdbService::route(path), Some(Route::OwnerChanges)));
        }
        assert_eq!(RtdbService::route(rtdb_paths::CHANGES), Some(Route::OwnerChanges));
        assert_eq!(require_owner_scope(true, false).unwrap_err().code(), tonic::Code::PermissionDenied);
        require_owner_scope(true, true).unwrap();
        require_owner_scope(false, false).unwrap();
    }

    #[test]
    fn retired_escrow_reads_have_no_data_route() {
        assert_eq!(RtdbService::route("/rtdb.v1.Rtdb/QueryEscrowCharge"), None);
        assert_eq!(RtdbService::route("/rtdb.v1.Rtdb/RecoverEscrowReceipt"), None);
    }

    #[test]
    fn an_unknown_data_method_is_unimplemented_with_a_typed_refusal() {
        let response = unimplemented();
        let code = response.headers().get("grpc-status").expect("grpc-status");
        assert_eq!(code, (tonic::Code::Unimplemented as i32).to_string().as_str());
        assert!(response.headers().contains_key("grpc-status-details-bin"), "the refusal rides in the status details");
    }

    #[test]
    fn owner_relay_is_negotiated_only_where_the_feed_handler_is_available() {
        let mut metadata = MetadataMap::new();
        metadata.append(REQUIRE_HEADER, OWNER_RELAY_FEATURE.parse().unwrap());
        assert!(rtdb_wire::pool_relay::owner_feed_path(rtdb_paths::CHANGES));
        assert_eq!(RtdbService::route(rtdb_paths::CHANGES), Some(Route::OwnerChanges));

        let reply = advertised_capabilities(true);
        let wire = v1::Capabilities::decode(reply.encode_to_vec().as_slice()).unwrap();
        assert_eq!(wire.features.iter().filter(|name| name.as_str() == OWNER_RELAY_FEATURE).count(), 1);
        require_features(&metadata, true).unwrap();

        let reply = advertised_capabilities(false);
        assert!(reply.features.iter().all(|name| name != OWNER_RELAY_FEATURE));
        let error = require_features(&metadata, false).unwrap_err();
        let refusal = crate::protocol::status::decode_status_refusal(&error).unwrap();
        assert!(matches!(&refusal.reason(), Some(Reason::Unsupported(feature)) if feature.feature == OWNER_RELAY_FEATURE));
        assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
    }

    #[test]
    fn scope_keys_are_available_on_every_listener() {
        for owner in [false, true] {
            assert!(advertised_capabilities(owner).features.iter().any(|name| name == "typed.scope-keys"));
        }
    }

    #[test]
    fn ranked_read_and_change_requirements_reach_direct_and_relayed_owners() {
        let required = "typed.delete-before-image,typed.change-projection,typed.change-transition,typed.vector-closed-distance";
        for owner in [false, true] {
            let reply = advertised_capabilities(owner);
            let decoded = v1::Capabilities::decode(reply.encode_to_vec().as_slice()).unwrap();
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
            require_features(forwarded.metadata(), owner).unwrap();
        }
    }

    fn erase() -> rtdb_adapter_api::v1::TransactRequest {
        rtdb_adapter_api::v1::TransactRequest {
            database_id: to_wire(rtdb_storage_encoding::coord::DatabaseId([9; 16])),
            retry_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(bytes::Bytes::from_static(&[5; 16]))) }),
            mutations: vec![proto::Mutation {

                op: Some(proto::mutation::Op::Erase(proto::EraseScope { scope_keys: vec![bytes::Bytes::from_static(b"subject-unit")] })),
            }],
            within: Some(proto::HistoryWindow::open()), bound: Some(rtdb_adapter_api::v1::transact_request::Bound::of(None)), incarnation: Some(rtdb_adapter_api::v1::transact_request::Incarnation::of(None)), ..Default::default()
        }
    }

    fn erases_only(request: &rtdb_adapter_api::v1::TransactRequest) -> bool {
        DecodedSubmit::decode(request, request.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26))
            .is_ok_and(|decoded| decoded.required_rights().contains(Right::Erase) && !decoded.required_rights().contains(Right::Write))
    }

    /// Pool ingress retries a submit session refused `rtdb/suspended` with an erasure wake only when its first submit
    /// asks only erasure; a write or a mixed submit keeps the refusal.
    #[test]
    fn a_suspended_submit_session_wakes_for_erasure_only_on_an_erase_only_first_submit() {
        assert!(erases_only(&erase()));
        let mut mixed = erase();
        mixed.mutations.push(proto::Mutation { op: Some(proto::mutation::Op::DeleteRow(proto::Delete { row: Some(proto::RowId {
            table: Some(proto::Table { schema: "app".into(), name: "notes".into() }),
            primary_key: rtdb_storage_encoding::row_key::row_key(b"tenant", b"a").into(),
        }), scope_keys: Vec::new() })) });
        assert!(!erases_only(&mixed), "an erase beside a delete is a write");
        let write = rtdb_adapter_api::v1::TransactRequest { mutations: vec![mixed.mutations[1].clone()], ..erase() };
        assert!(!erases_only(&write), "a write never wakes a suspended database");
        assert!(!erases_only(&rtdb_adapter_api::v1::TransactRequest { mutations: Vec::new(), ..erase() }), "a submit with no mutation erases nothing");
    }

    #[tokio::test]
    async fn table_versions_at_read_and_submit_cuts() {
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
        use rtdb_cell::maintenance::due_store::DueStore;
        use rtdb_history::attachment::{placement::AttachmentGeneration, access::AttachmentAccess};
        use rtdb_database::{attached::{LocalAttachment, LocalCatalog}, serving::{HostedDatabase, ServingAttachment}};
        use rtdb_grpc::{admission::AdmissionLayer, origin::RequestOrigin, router::ListenerRouter};
        use rtdb_schema::model::{TableDef, TableName};
        use rtdb_submit::submit::{Mutation, PutRow, Submit};
        use rtdb_storage_encoding::coord::LogId;
        use rtdb_value::timestamp::Timestamp;
        use tokio_util::sync::CancellationToken;
        use tonic::body::Body;
        use tower::Service;
        use uuid::Uuid;
        use rtdb_cell::test_support::hosted_cell::HostedCell;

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
            router: ListenerRouter,
        }
        impl Service<http::Request<Body>> for LocalGrpcChannel {
            type Response = http::Response<Body>;
            type Error = Infallible;
            type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

            fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                <ListenerRouter as Service<http::Request<Body>>>::poll_ready(&mut self.router, cx)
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
            ports.restore_time_fence_reader = Some(rtdb_cell::databases::restore_time_fence_reader(registers.control_records()));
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

        let service = RtdbService::new(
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
        let mut router = ListenerRouter::new(rtdb_effects::system::monotonic());
        router.routes().register(admission.admit(service));
        let mut client = RtdbClient::new(LocalGrpcChannel { router });

        const KEY_PREFIX: &[u8] = b"p";
        let grants_table = TableName::new("app", "grants").unwrap();
        let expect = |catalog: Option<u64>, tables: &[(&str, Option<u64>)]| proto::VersionExpectation {
            catalog,
            erasure: None,
            tables: tables.iter().map(|&(name, version)| proto::TableVersionExpectation {
                table: Some(proto::Table { schema: "app".into(), name: name.into() }), version,
            }).collect(),
        };
        let read = |at: Option<u64>, expect_versions: proto::VersionExpectation| Request::new(v1::QueryRequest {
            database: "orders".into(),
            identity: Some(v1::query_request::Identity::DatabaseId(to_wire(db_id))),
            selector: at.map(v1::query_request::Selector::At),
            expect_versions: Some(expect_versions),
            ..Default::default()
        });
        let mismatch_of = |refusal: proto::Refusal| {
            assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
            match refusal.reason() {
                Some(proto::Reason::VersionMismatch(mismatch)) => mismatch,
                other => panic!("expected a version mismatch, got {other:?}"),
            }
        };
        let refused = |status: Status| {
            assert_eq!(status.code(), tonic::Code::FailedPrecondition);
            mismatch_of(crate::protocol::status::decode_status_refusal(&status).unwrap())
        };
        async fn first_page(response: Response<tonic::Streaming<v1::QueryFrame>>) -> proto::ReadPage {
            let mut stream = response.into_inner();
            let first = stream.message().await.unwrap().unwrap();
            while stream.message().await.unwrap().is_some() {}
            match first.outcome {
                Some(v1::query_frame::Outcome::Page(page)) => page,
                other => panic!("expected a page, got {other:?}"),
            }
        }
        async fn submitted(client: &mut RtdbClient<LocalGrpcChannel>, body: rtdb_adapter_api::v1::TransactRequest) -> rtdb_adapter_api::v1::receipt::Outcome {
            let last = client.transact(body).await.unwrap().into_inner().outcome;
            last.expect("a final submit outcome")
        }
        let submit = |retry: u8, ops: Vec<Mutation>| Submit {
            blinding: None,
            database_id: LogId::of(db_id).bytes(),
            retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([retry.max(1); 16]).unwrap(),
            guards: vec![],
            ops,

            within: None,
        };
        let put = |id: &[u8], holder: &str| Mutation::Put {
            table: grants_table.clone(),
            row: PutRow {
                key: rtdb_schema::model::PrimaryKey { prefix: KEY_PREFIX.to_vec(), suffix: id.to_vec() }, units: Default::default(), valid_from: None, valid_to: None, expires: None,
                columns: BTreeMap::from([("holder".to_owned(), rtdb_submit::submit::Term::Value(rtdb_schema::model::Value::Utf8(holder.into())))]),

            },
        };
        let body = |submit: &Submit| {
            rtdb_adapter_api::typed::submit_to_wire(submit, db_id, "orders", None, None).unwrap()
        };

        // A guessed expectation learns the versions in one round trip, naming exactly the entry that differed.
        let learned = refused(client.read(read(None, expect(Some(u64::MAX), &[]))).await.err().unwrap());
        assert_eq!(
            rtdb_adapter_api::typed::table_versions::version_mismatch_from_wire(&learned).unwrap().mismatch.changed,
            rtdb_domain::table_versions::VersionChange { catalog: true, erasure: false, tables: vec![] },
        );
        assert_eq!(learned.cut.as_ref().map(|cut| cut.database_id.as_ref()), Some(db_id.0.as_slice()));
        assert_eq!(learned.history_truncated, Some(false));
        let base = learned.observed.unwrap();

        // A table that nothing has written has version 0, whether or not it is defined, and an expected 0 holds for it.
        let observed = first_page(client.read(read(None, expect(None, &[("grants", None), ("notes", Some(0))]))).await.unwrap()).await;
        assert_eq!(learned.cut, observed.cut);
        assert!(observed.witnessed_hi_micros.is_some_and(|hi| hi >= 100));
        assert!(observed.witnessed_lo_micros.is_some() && observed.witnessed_lo_micros <= observed.witnessed_hi_micros);
        assert_eq!(observed.versions.unwrap().tables.iter().map(|table| table.version).collect::<Vec<_>>(), vec![Some(0), Some(0)]);

        // A definition advances the catalog and the table that it defines once.
        let definition = Mutation::Define(TableDef {
            table: grants_table.clone(),
            columns: vec![rtdb_schema::model::ColumnDef { name: "holder".into(), ty: rtdb_schema::model::ColumnType::Utf8, nullable: true, backfill: None }],
            indexes: vec![], valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        });
        match submitted(&mut client, body(&submit(1, vec![definition]))).await {
            rtdb_adapter_api::v1::receipt::Outcome::Applied(_) => {}
            other => panic!("the defining submit applies, got {other:?}"),
        }
        let declared = first_page(client.read(read(None, expect(Some(base.catalog.unwrap() + 1), &[("grants", None), ("notes", None)]))).await.unwrap()).await;
        assert_eq!(declared.versions.as_ref().unwrap().tables.iter().map(|table| table.version).collect::<Vec<_>>(), vec![Some(1), Some(0)]);
        let before = declared.cut.unwrap().position.unwrap();
        let current = expect(None, &[("grants", Some(1))]);

        // A put advances the table of its row.
        let guarded = |retry| rtdb_adapter_api::v1::TransactRequest {
            expect_versions: Some(current.clone()),
            ..body(&submit(retry, vec![put(b"g1", "alice")]))
        };
        let applied = match submitted(&mut client, guarded(2)).await {
            rtdb_adapter_api::v1::receipt::Outcome::Applied(applied) => applied,
            other => panic!("the put applies, got {other:?}"),
        };

        // A stale read is refused with the observed versions, its evaluated cut, and exactly the entry of the table as changed.
        let stale = refused(client.read(read(None, current.clone())).await.err().unwrap());
        assert_eq!(
            rtdb_adapter_api::typed::table_versions::version_mismatch_from_wire(&stale).unwrap().mismatch.changed,
            rtdb_domain::table_versions::VersionChange { catalog: false, erasure: false, tables: vec![0] },
        );
        assert_eq!(stale.expected.as_ref(), Some(&current));
        assert_eq!(stale.cut, applied.cut);
        assert_eq!(stale.history_truncated, Some(false));
        let after = stale.observed.unwrap();
        assert_eq!(after.tables[0].version, Some(2));

        // The other table does not move, and a read at the earlier cut checks that cut's versions.
        let isolated = first_page(client.read(read(None, expect(None, &[("notes", Some(0))]))).await.unwrap()).await;
        assert_eq!(isolated.versions.unwrap().tables[0].version, Some(0));
        match submitted(&mut client, guarded(2)).await {
            rtdb_adapter_api::v1::receipt::Outcome::Applied(replayed) => assert_eq!((&replayed.cut, applied.replayed, replayed.replayed), (&applied.cut, false, true)),
            other => panic!("expected receipt replay, got {other:?}"),
        }
        let rtdb_adapter_api::v1::receipt::Outcome::Refusal(refusal) = submitted(&mut client, guarded(3)).await else {
            panic!("a stale version of the table must refuse the fresh submit");
        };
        let mismatch = mismatch_of(refusal);
        assert_eq!(mismatch.observed, Some(after));
        assert_eq!(rtdb_adapter_api::typed::table_versions::version_mismatch_from_wire(&mismatch).unwrap().mismatch.changed.tables, vec![0]);
        let mut partial = guarded(3);
        partial.expect_versions = Some(expect(base.catalog, &[("grants", Some(1)), ("notes", None)]));
        let rtdb_adapter_api::v1::receipt::Outcome::Refusal(refusal) = submitted(&mut client, partial).await else {
            panic!("a partial expectation cannot omit a checked mismatch");
        };
        let mismatch = mismatch_of(refusal);
        assert_eq!(rtdb_adapter_api::typed::table_versions::version_mismatch_from_wire(&mismatch).unwrap().mismatch.changed,
            rtdb_domain::table_versions::VersionChange { catalog: true, erasure: false, tables: vec![0] });
        assert_eq!(mismatch.observed.unwrap().tables[1].version, Some(0));
        let historical = first_page(client.read(read(Some(before), current)).await.unwrap()).await;
        assert_eq!(historical.witnessed_hi_micros, None);
        assert_eq!(historical.witnessed_lo_micros, None);
        assert_eq!(historical.versions.unwrap().tables[0].version, Some(1));

        // The refreshed expectation hits at the applied cut.
        let refreshed = first_page(client.read(read(None, expect(None, &[("grants", Some(2))]))).await.unwrap()).await;
        let answered = refreshed.cut.unwrap().position.unwrap();
        assert_eq!(answered, applied.cut.unwrap().position.unwrap());

        // A head read that 129 later advances overtake before its versions are checked: the head that answered it still
        // knows them, while a new read at that now historical cut finds them retired.
        let overtaken = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory))
            .with_attachment_access(AttachmentAccess::Open)
            .adapter_read_columnar(
                Vec::new(), None, rtdb_adapter_feeds::feeds::AdapterReadEvidence::None, &rtdb_domain::scope::ScopeFilter::Database,
                &CancellationToken::new(), false,
            ).await.unwrap();
        assert_eq!(overtaken.rows.cut.basis.position(), answered);
        for retry in 4..4 + 129u8 {
            match submitted(&mut client, body(&submit(retry, vec![put(&[retry], "alice")]))).await {
                rtdb_adapter_api::v1::receipt::Outcome::Applied(_) => {}
                other => panic!("the put applies, got {other:?}"),
            }
        }
        let checked = crate::protocol::table_versions::expectation(Some(&expect(None, &[("grants", Some(2))]))).unwrap().unwrap();
        let kept = overtaken.versions.check_at(rtdb_storage_encoding::coord::Version(answered), &checked).unwrap().unwrap();
        assert_eq!(kept.tables, vec![2]);
        let retired = client.read(read(Some(answered), expect(None, &[("grants", Some(2))]))).await.err().unwrap();
        let refusal = crate::protocol::status::decode_status_refusal(&retired).unwrap();
        assert!(matches!(refusal.reason(), Some(proto::Reason::CutRetired(_))), "{refusal:?}");
        let observing = first_page(client.read(read(Some(answered), expect(None, &[("grants", None)]))).await.unwrap()).await;
        assert_eq!((observing.cut.unwrap().position.unwrap(), observing.versions), (answered, None));
        let truncated_mismatch = refused(client.read(read(None, expect(None, &[("grants", Some(2))]))).await.err().unwrap());
        assert_eq!(truncated_mismatch.history_truncated, Some(true));
        assert!(truncated_mismatch.cut.as_ref().is_some_and(|cut| cut.position > Some(answered)));

        use proto::{history_pin_order::{Action, Hold}, history_pin_receipt::Outcome};
        let cut = truncated_mismatch.cut.unwrap();
        let mut order = proto::HistoryPinOrder {
            database: "orders".into(), database_id: to_wire(db_id), id: Some(42),
            action: Some(Action::Read(Hold { after: cut.position, until_micros: Some(cut.time_micros.unwrap() + 60_000_000) })),
        };
        let placed = client.history_pin(order.clone()).await.unwrap().into_inner();
        assert!(matches!(&placed.outcome, Some(Outcome::Recorded(record)) if record.position > cut.position));
        assert_eq!(client.history_pin(order.clone()).await.unwrap().into_inner(), placed);
        order.action = Some(Action::Release(proto::Empty {}));
        let other = proto::HistoryPinOrder { database_id: to_wire(DatabaseId([43; 16])), ..order.clone() };
        assert!(client.history_pin(other).await.is_err());
        for _ in 0..2 {
            let released = client.history_pin(order.clone()).await.unwrap().into_inner();
            assert!(matches!(released.outcome, Some(Outcome::Released(_))));
        }
        drop(seat);
    }

    #[tokio::test]
    async fn a_read_version_mismatch_short_circuits_before_query_scan_and_page_io() {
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
        use rtdb_cell::maintenance::due_store::DueStore;
        use rtdb_history::attachment::{placement::AttachmentGeneration, access::AttachmentAccess};
        use rtdb_database::{attached::{LocalAttachment, LocalCatalog}, serving::{CommittedReadOutcome, HostedDatabase, ServingAttachment}};
        use rtdb_grpc::{admission::AdmissionLayer, origin::RequestOrigin, router::ListenerRouter};
        use rtdb_read::{filter::Predicate, query::{Projection, Query, Shape}};
        use rtdb_submit::submit::{Mutation, PutRow, Submit};
        use rtdb_schema::model::{TableDef, TableName};
        use rtdb_storage_encoding::coord::LogId;
        use rtdb_value::timestamp::Timestamp;
        use tokio_util::sync::CancellationToken;
        use tonic::body::Body;
        use tower::Service;
        use uuid::Uuid;
        use rtdb_cell::test_support::hosted_cell::HostedCell;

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
            router: ListenerRouter,
        }
        impl Service<http::Request<Body>> for LocalGrpcChannel {
            type Response = http::Response<Body>;
            type Error = Infallible;
            type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

            fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                <ListenerRouter as Service<http::Request<Body>>>::poll_ready(&mut self.router, cx)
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
            ports.restore_time_fence_reader = Some(rtdb_cell::databases::restore_time_fence_reader(registers.control_records()));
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

        let service = RtdbService::new(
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
        let mut router = ListenerRouter::new(rtdb_effects::system::monotonic());
        router.routes().register(admission.admit(service));
        let mut client = RtdbClient::new(LocalGrpcChannel { router });

        const KEY_PREFIX: &[u8] = b"p";
        let grants_table = TableName::new("app", "grants").unwrap();
        let missing_table = TableName::new("app", "never_opened").unwrap();
        let submit = |retry: u8, ops: Vec<Mutation>| Submit {
            blinding: None,
            database_id: LogId::of(db_id).bytes(),
            retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([retry.max(1); 16]).unwrap(),
            guards: vec![],
            ops,

            within: None,
        };
        let body = |submit: &Submit| {
            rtdb_adapter_api::typed::submit_to_wire(submit, db_id, "orders", None, None).unwrap()
        };
        async fn submitted(client: &mut RtdbClient<LocalGrpcChannel>, body: rtdb_adapter_api::v1::TransactRequest) -> proto::Applied {
            let last = client.transact(body).await.unwrap().into_inner().outcome;
            match last {
                Some(rtdb_adapter_api::v1::receipt::Outcome::Applied(applied)) => applied,
                other => panic!("expected Applied, got {other:?}"),
            }
        }

        let definition = Mutation::Define(TableDef {
            table: grants_table.clone(),
            columns: vec![rtdb_schema::model::ColumnDef { name: "holder".into(), ty: rtdb_schema::model::ColumnType::Utf8, nullable: true, backfill: None }],
            indexes: vec![], valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        });
        let put = Mutation::Put {
            table: grants_table.clone(),
            row: PutRow {
                key: rtdb_schema::model::PrimaryKey { prefix: KEY_PREFIX.to_vec(), suffix: b"g1".to_vec() }, units: Default::default(), valid_from: None, valid_to: None, expires: None,
                columns: BTreeMap::from([("holder".to_owned(), rtdb_submit::submit::Term::Value(rtdb_schema::model::Value::Utf8("alice".into())))]),

            },
        };
        let applied = submitted(&mut client, body(&submit(1, vec![definition, put]))).await;
        let expected_cut = applied.cut.clone().unwrap();

        // A query naming an unknown table fails with VersionMismatch (NOT UnknownTable) when versions mismatch,
        // proving the version check short-circuits before query planning or table/section opening.
        let missing_query = Query {
            predicate: Predicate {
                table: missing_table,
                partition_in: std::collections::BTreeSet::from([KEY_PREFIX.to_vec()]),
                partition_prefixes: Default::default(),
                valid: rtdb_read::filter::ValidSelect::All,
                filter: None,
            },
            shape: Shape::Count,
            staged: Default::default(),
            section_after: None,
        };
        let grants_wire = proto::Table { schema: "app".into(), name: "grants".into() };
        let stale_wire = proto::VersionExpectation {
            catalog: Some(0),
            erasure: None,
            tables: vec![proto::TableVersionExpectation { table: Some(grants_wire.clone()), version: Some(0) }],
        };
        let status = client.read(Request::new(v1::QueryRequest {
            database: "orders".into(),
            identity: Some(v1::query_request::Identity::DatabaseId(to_wire(db_id))),
            queries: vec![rtdb_adapter_api::typed::query_to_wire(&missing_query, None).unwrap()],
            expect_versions: Some(stale_wire.clone()),
            report_work: true,
            ..Default::default()
        })).await.err().unwrap();
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        let refusal = crate::protocol::status::decode_status_refusal(&status).unwrap();
        let Some(proto::Reason::VersionMismatch(mismatch)) = refusal.reason() else {
            panic!("expected VersionMismatch before table lookup, got {refusal:?}");
        };
        assert_eq!(mismatch.cut, Some(expected_cut.clone()));
        assert_eq!(
            rtdb_adapter_api::typed::table_versions::version_mismatch_from_wire(&mismatch).unwrap().mismatch.changed,
            rtdb_domain::table_versions::VersionChange { catalog: true, erasure: false, tables: vec![0] },
        );
        let observed = mismatch.observed.unwrap();
        assert!(observed.catalog.unwrap() >= 1);
        assert!(observed.tables[0].version.unwrap() >= 1);

        // Direct HostedDatabase pre-scan check on a real table scan records zero query work on mismatch,
        // and executes the scan with the observed versions on a match.
        let real_query = Query {
            predicate: Predicate {
                table: grants_table,
                partition_in: std::collections::BTreeSet::from([KEY_PREFIX.to_vec()]),
                partition_prefixes: Default::default(),
                valid: rtdb_read::filter::ValidSelect::All,
                filter: None,
            },
            shape: Shape::PrimaryRows { project: Projection::All, limit: 10, after: None, include_system_from: false },
            staged: Default::default(),
            section_after: None,
        };
        let stale_typed = crate::protocol::table_versions::expectation(Some(&stale_wire)).unwrap().unwrap();
        let mismatch_report = rtdb_query::sections::read::ReadReport::from(true);
        let outcome = direct.adapter_read_columnar_bounded(
            vec![real_query.clone()],
            None,
            rtdb_adapter_feeds::feeds::AdapterReadEvidence::None,
            &rtdb_domain::scope::ScopeFilter::Database,
            &CancellationToken::new(),
            mismatch_report.clone(),
            None,
            Some(&stale_typed),
            true,
        ).await.unwrap();
        match outcome {
            CommittedReadOutcome::VersionMismatch { cut, mismatch, history_truncated, .. } => {
                assert_eq!(Some(cut.basis.position()), expected_cut.position);
                assert!(mismatch.changed.catalog);
                assert_eq!(mismatch.changed.tables, vec![0]);
                assert!(!history_truncated);
            }
            _ => panic!("expected pre-scan VersionMismatch"),
        }
        assert!(mismatch_report.refused().is_empty(), "pre-scan mismatch must execute zero query scans");

        let fresh_wire = proto::VersionExpectation {
            catalog: observed.catalog,
            erasure: None,
            tables: vec![proto::TableVersionExpectation { table: Some(grants_wire), version: observed.tables[0].version }],
        };
        let fresh_reply = client.read(Request::new(v1::QueryRequest {
            database: "orders".into(),
            identity: Some(v1::query_request::Identity::DatabaseId(to_wire(db_id))),
            queries: vec![rtdb_adapter_api::typed::query_to_wire(&real_query, None).unwrap()],
            expect_versions: Some(fresh_wire),
            report_work: true,
            ..Default::default()
        })).await.unwrap().into_inner().message().await.unwrap().unwrap();
        let Some(v1::query_frame::Outcome::Page(page)) = fresh_reply.outcome else {
            panic!("expected ReadPage on matching versions");
        };
        assert_eq!(page.cut, Some(expected_cut));
        assert_eq!(page.versions.as_ref().map(|e| e.catalog), Some(observed.catalog));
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
        use rtdb_cell::maintenance::due_store::DueStore;
        use rtdb_history::attachment::{placement::AttachmentGeneration, access::AttachmentAccess};
        use rtdb_database::{attached::{LocalAttachment, LocalCatalog}, serving::{HostedDatabase, ServingAttachment}};
        use rtdb_grpc::{admission::AdmissionLayer, origin::RequestOrigin, router::ListenerRouter};
        use rtdb_read::{
            filter::{Column, Compare, Filter, Predicate, ValidSelect},
            query::{Projection, Query, Shape},
        };
        use rtdb_submit::submit::{Mutation, PutRow, Submit};
        use rtdb_schema::model::{TableDef, TableName, Value as TV};
        use rtdb_storage_encoding::coord::LogId;
        use rtdb_value::timestamp::Timestamp;
        use tokio_util::sync::CancellationToken;
        use tonic::body::Body;
        use tower::Service;
        use uuid::Uuid;
        use rtdb_cell::test_support::hosted_cell::HostedCell;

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
            router: ListenerRouter,
        }
        impl Service<http::Request<Body>> for LocalGrpcChannel {
            type Response = http::Response<Body>;
            type Error = Infallible;
            type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

            fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                <ListenerRouter as Service<http::Request<Body>>>::poll_ready(&mut self.router, cx)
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
            ports.restore_time_fence_reader = Some(rtdb_cell::databases::restore_time_fence_reader(registers.control_records()));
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

        let service = RtdbService::new(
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
        let mut router = ListenerRouter::new(rtdb_effects::system::monotonic());
        router.routes().register(admission.admit(service));
        let mut client = RtdbClient::new(LocalGrpcChannel { router });

        const KEY_PREFIX: &[u8] = b"p";
        let items_table = TableName::new("app", "items").unwrap();
        let submit = |retry: u8, ops: Vec<Mutation>| Submit {
            blinding: None,
            database_id: LogId::of(db_id).bytes(),
            retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([retry.max(1); 16]).unwrap(),
            guards: vec![],
            ops,

            within: None,
        };
        let body = |submit: &Submit| {
            rtdb_adapter_api::typed::submit_to_wire(submit, db_id, "itemsdb", None, None).unwrap()
        };
        let definition = Mutation::Define(TableDef {
            table: items_table.clone(),
            columns: vec![rtdb_schema::model::ColumnDef { name: "holder".into(), ty: rtdb_schema::model::ColumnType::Utf8, nullable: true, backfill: None }],
            indexes: vec![], valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        });
        let ops = vec![
            definition,
            Mutation::Put {
                table: items_table.clone(),
                row: PutRow {
                    key: rtdb_schema::model::PrimaryKey { prefix: KEY_PREFIX.to_vec(), suffix: b"k1".to_vec() }, units: Default::default(), valid_from: None, valid_to: None, expires: None,
                    columns: BTreeMap::from([("holder".to_owned(), rtdb_submit::submit::Term::Value(TV::Utf8("alice".into())))]),

                },
            },
            Mutation::Put {
                table: items_table.clone(),
                row: PutRow {
                    key: rtdb_schema::model::PrimaryKey { prefix: KEY_PREFIX.to_vec(), suffix: b"k2".to_vec() }, units: Default::default(), valid_from: None, valid_to: None, expires: None,
                    columns: BTreeMap::from([("holder".to_owned(), rtdb_submit::submit::Term::Value(TV::Utf8("bob".into())))]),

                },
            },
        ];
        let receipt = client.transact(body(&submit(1, ops))).await.unwrap().into_inner();
        assert!(matches!(receipt.outcome, Some(rtdb_adapter_api::v1::receipt::Outcome::Applied(_))));

        let point_query = Query {
            predicate: Predicate {
                table: items_table,
                partition_in: std::collections::BTreeSet::from([KEY_PREFIX.to_vec()]),
                partition_prefixes: Default::default(),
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

        // 1. A non-transactional read (the default) returns exact rows and holds no witness.
        let omitted_reply = client.read(Request::new(v1::QueryRequest {
            database: "itemsdb".into(),
            identity: Some(v1::query_request::Identity::DatabaseId(to_wire(db_id))),
            queries: vec![wire_query.clone()],
            ..Default::default()
        })).await.unwrap().into_inner().message().await.unwrap().unwrap();
        let Some(v1::query_frame::Outcome::Page(omitted_page)) = omitted_reply.outcome else {
            panic!("expected ReadPage");
        };
        assert_eq!(omitted_page.answers.len(), 1);
        assert!(omitted_page.answers[0].witness.is_none());
        let held_after_omitted = store.list(Some(&held_prefix)).await.unwrap();
        assert!(held_after_omitted.is_empty(), "a non-transactional read must hold no witness");

        // 2. A transactional read (`request_query_witnesses: true`) returns identical rows AND holds its witness in ephemeral custody.
        let default_reply = client.read(Request::new(v1::QueryRequest {
            database: "itemsdb".into(),
            identity: Some(v1::query_request::Identity::DatabaseId(to_wire(db_id))),
            queries: vec![wire_query.clone()],
            request_query_witnesses: true,
            ..Default::default()
        })).await.unwrap().into_inner().message().await.unwrap().unwrap();
        let Some(v1::query_frame::Outcome::Page(default_page)) = default_reply.outcome else {
            panic!("expected ReadPage");
        };
        assert_eq!(default_page.answers.len(), 1);
        assert_eq!(omitted_page.answers[0].answer, default_page.answers[0].answer);
        assert!(default_page.answers[0].witness.is_some());
        let held_after_default = store.list(Some(&held_prefix)).await.unwrap();
        assert_eq!(held_after_default.len(), 1);

        // An unwitnessed read at a named position returns the same rows, holds nothing and carries the seal only when asked.
        let named = v1::QueryRequest {
            database: "itemsdb".into(),
            identity: Some(v1::query_request::Identity::DatabaseId(to_wire(db_id))),
            selector: Some(v1::query_request::Selector::At(default_page.cut.as_ref().unwrap().position.unwrap())),
            queries: vec![wire_query.clone()],
            ..Default::default()
        };
        for (request, sealed) in [
            (named.clone(), true),
            (v1::QueryRequest { unwitnessed: true, ..named.clone() }, false),
            (v1::QueryRequest { unwitnessed: true, require_cut_evidence: true, ..named }, true),
        ] {
            let reply = client.read(Request::new(request)).await.unwrap().into_inner().message().await.unwrap().unwrap();
            let Some(v1::query_frame::Outcome::Page(page)) = reply.outcome else {
                panic!("expected ReadPage");
            };
            let rows = |page: &proto::ReadPage| match &page.answers[0].answer {
                Some(proto::answer::Answer::Rows(rows)) => rows.arrow_ipc.clone(),
                other => panic!("expected rows, received {other:?}"),
            };
            assert_eq!(rows(&page), rows(&default_page));
            assert_eq!(page.evidence.is_some(), sealed);
            assert!(page.answers[0].witness.is_none());
        }
        assert_eq!(store.list(Some(&held_prefix)).await.unwrap().len(), 1);

        // 3. Flush both sys.definitions and app.items, warm once, then verify warm reads do ZERO BufferPool misses and ZERO new held witnesses.
        assert!(direct.health().finish_block().await.unwrap());
        let warm_seed = client.read(Request::new(v1::QueryRequest {
            database: "itemsdb".into(),
            identity: Some(v1::query_request::Identity::DatabaseId(to_wire(db_id))),
            queries: vec![wire_query.clone()],
            ..Default::default()
        })).await.unwrap().into_inner().message().await.unwrap().unwrap();
        let Some(v1::query_frame::Outcome::Page(seed_page)) = warm_seed.outcome else {
            panic!("expected ReadPage after flush");
        };
        assert_eq!(seed_page.answers[0].answer, default_page.answers[0].answer);
        assert!(seed_page.answers[0].witness.is_none());

        let misses_after_warm = pool.budget().misses();
        let decodes_after_warm = pool.budget().page_decodes();
        for _ in 0..3 {
            let reply = client.read(Request::new(v1::QueryRequest {
                database: "itemsdb".into(),
                identity: Some(v1::query_request::Identity::DatabaseId(to_wire(db_id))),
                queries: vec![wire_query.clone()],
                ..Default::default()
            })).await.unwrap().into_inner().message().await.unwrap().unwrap();
            let Some(v1::query_frame::Outcome::Page(page)) = reply.outcome else {
                panic!("expected warm ReadPage");
            };
            assert_eq!(page.answers[0].answer, default_page.answers[0].answer);
            assert!(page.answers[0].witness.is_none());
        }
        assert_eq!(pool.budget().misses(), misses_after_warm, "warm post-flush reads must incur zero BufferPool misses");
        assert_eq!(pool.budget().page_decodes(), decodes_after_warm, "warm post-flush reads must incur zero page decodes");
        assert_eq!(store.list(Some(&held_prefix)).await.unwrap().len(), 1);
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
        assert!(matches!(refusal.reason(), Some(Reason::InvalidRequest(_))));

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
        assert!(forwarded.metadata().contains_key(TIMEOUT_HEADER));

        let expired = monotonic.now();
        let err = relayed_with_deadline(&metadata, (), monotonic.as_ref(), Some(expired), RefusalEffect::NotApplied).unwrap_err();
        assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
    }

    #[tokio::test]
    async fn statement_stream_retains_the_lane_and_preserves_session_status_details() {
        let gate = LaneConcurrencyGate::with_total(1);
        let controls = RequestControls {
            lane: TrafficLane::Interactive, deadline: None,
            _scan_permit: Some(gate.try_acquire(TrafficLane::Interactive).unwrap()),
        };
        let details = bytes::Bytes::from_static(b"session refusal");
        let status = Status::with_details(tonic::Code::Aborted, "session", details.clone());
        let replies = futures::stream::iter([Ok(v1::QueryFrame::default()), Err(status)]).boxed();
        let mut frames = RtdbService::query_replies(replies, controls, None, ReadReport::default(), false);
        assert!(frames.next().await.unwrap().is_ok());
        assert_eq!(gate.snapshot().active_total(), 1);
        let error = frames.next().await.unwrap().unwrap_err();
        assert_eq!(error.code(), tonic::Code::Aborted);
        assert_eq!(error.details(), details.as_ref());
        drop(frames);
        assert_eq!(gate.snapshot().active_total(), 0);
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
            let replies = futures::stream::iter([Ok(v1::QueryFrame::default())]).boxed();
            RtdbService::query_replies(replies, controls, Some(charged), ReadReport::default(), false)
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
        let replies = futures::stream::iter([Ok(v1::QueryFrame::default())]).chain(futures::stream::pending()).boxed();
        let mut stream = RtdbService::query_replies(
            replies, controls, Some(charge(&memory, 32, 1).unwrap()), ReadReport::default(), false,
        );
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
        let mut req = http::Request::builder().uri("/rtdb.v1.Rtdb/Query").body(Body::empty()).unwrap();
        req.headers_mut().insert("authorization", "Basic cnRkYjo=".parse().unwrap());
        if let Some(timeout) = timeout {
            req.headers_mut().insert(TIMEOUT_HEADER, timeout.parse().unwrap());
        }
        req.extensions_mut().insert(RequestOrigin {
            remote: Some(std::net::SocketAddr::from(([127, 0, 0, 1], 9))),
            proof: ConnectionProof::Anonymous,
            listener: rtdb_auth::ListenerAuth::Plain,
            ..Default::default()
        });

        #[derive(Clone)]
        struct CaptureAdmitted(Arc<Mutex<Option<Admitted>>>, Option<Duration>);
        impl NamedService for CaptureAdmitted { const NAME: &'static str = rtdb_paths::SERVICE; }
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
        let outer = <RtdbService as AdmittedRoutes>::stopped(Stop::StatementTime, WriteState::Reads);
        assert_eq!(outer.message(), read_time_status(RefusalEffect::NotApplied).message());
    }

    #[tokio::test]
    async fn tx_status_rejects_an_unsupported_requirement_before_statement_dispatch() {
        let service = RtdbService::with_scan_admission(
            Arc::new(NoDatabases), rtdb_effects::system::monotonic(), rtdb_effects::system::wall(),
            DataRoutes::Catalog, None, LaneConcurrencyGate::with_total(1), Duration::from_secs(300),
        );
        let mut request = Request::new(v1::TxStatusRequest::default());
        request.metadata_mut().insert(REQUIRE_HEADER, "typed.future".parse().unwrap());
        let error = service.tx_status(request).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        let refusal = crate::protocol::status::decode_status_refusal(&error).unwrap();
        assert!(matches!(refusal.reason(), Some(proto::Reason::Unsupported(feature)) if feature.feature == "typed.future"));
        assert_eq!(refusal.effect(), proto::refusal::Effect::MayHaveApplied);
        assert!(refusal.appended_nothing);
    }

    #[tokio::test]
    async fn statements_and_sections_share_listener_requirements_and_scan_capacity() {
        let gate = LaneConcurrencyGate::with_total(1);
        let service = RtdbService::with_scan_admission(
            Arc::new(NoDatabases), rtdb_effects::system::monotonic(), rtdb_effects::system::wall(),
            DataRoutes::Catalog, None, Arc::clone(&gate), Duration::from_secs(300),
        );
        let admitted = admitted_root().await;
        let _busy = gate.try_acquire(TrafficLane::Interactive).unwrap();
        for body in [
            v1::QueryRequest { queries: vec![v1::tables::Query::statement("select 1")], ..Default::default() },
            v1::QueryRequest { identity: Some(v1::query_request::Identity::ByName(proto::Empty {})), ..Default::default() },
        ] {
            let mut request = Request::new(body.clone());
            request.metadata_mut().insert(REQUIRE_HEADER, "typed.future".parse().unwrap());
            let missing = service.query(request).await.err().unwrap();
            assert_eq!(missing.code(), tonic::Code::FailedPrecondition);

            let mut request = Request::new(body);
            request.extensions_mut().insert(admitted.clone());
            let full = service.query(request).await.err().unwrap();
            assert_eq!(full.code(), tonic::Code::ResourceExhausted);
        }
    }

    #[tokio::test]
    async fn data_service_scan_admission_preserves_interactive_headroom_and_fast_rejects_expired_deadlines() {
        use rtdb_database::serving::ServingCatalog;
        use rtdb_value::error::Overload;

        let monotonic = rtdb_effects::system::monotonic();
        let wall = rtdb_effects::system::wall();
        let service = RtdbService::with_scan_admission(
            Arc::new(NoDatabases),
            monotonic,
            wall,
            DataRoutes::Catalog,
            None,
            LaneConcurrencyGate::new(LaneConcurrencyLimits::new(4, 2, 2, 1)),
            Duration::from_secs(300),
        );
        assert_eq!(service.statement_time(rtdb_paths::QUERY), Some(Duration::from_secs(300)));
        for path in [rtdb_paths::CHANGES, rtdb_paths::TRANSACT] {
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
