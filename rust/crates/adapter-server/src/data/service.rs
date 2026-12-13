//! The passive tonic gRPC service `rtdb.data.v1.Data` (Pass N §3.3): typed-table reads, submits, the typed change
//! feed, holds, writer handoff, erase status, and the data directory reads, served on the pool's one HTTP/2 listener
//! behind the shared admission ([`rtdb_grpc::admission`]).
//!
//! Each RPC decodes its typed request, resolves the database its `database` field names (on this node's catalog, or
//! through pool ingress, which may relay a writer call to the writer's node over [`rtdb_adapter_api::DataClient`]),
//! binds the call to that database under the admitted principal and the request's `writer_epoch`, and answers through
//! the transport-free verbs ([`crate::protocol::verbs`]). Every reply is re-checked against the call's
//! attachment before it leaves, and every read page is handed to the connection's answer egress under its custody
//! delivery grant.

mod publication;
mod fences;
mod globals;
mod owner_counters;
mod index_coverage;
mod reaction_lanes;
mod family_subjects;

use rtdb_adapter_api::evidence::{certificate::CutVerifier, edep};
use crate::protocol::status::observe_wire_edep;
use rtdb_adapter_api::status::invalid_request_status;
use crate::protocol::database::to_wire;
use std::{
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use futures::{Stream, StreamExt, stream::BoxStream};
use prost::Message;
use rtdb_adapter_api::{DataClient, data_paths};
use rtdb_auth::Right;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_database::ReadConsistency;
use rtdb_database::delivery::{DeliveryCutoff, DeliveryGrant, egress::{ConnectionEgress, routed_answer_cutoff}};
use crate::cell::heads::route::{BoundHeads, NodeHeads, OwnerFeedOpen, OwnerFeedPort};
use crate::protocol::{
    DecodedSubmit, ReadStream, RefusalEffect,
    proto::{self, SubmitRequest, refusal::Reason},
    status::{
        cancelled_status, forbidden_status, internal_status, read_status, status_from_anomaly,
        status_from_external, status_from_refusal, unavailable_status, unsupported_status,
    },
    verbs,
};
use rtdb_auth::chain::ChainAdmission;
use rtdb_grpc::admission::{Admitted, AdmittedRoutes, Route};
use rtdb_grpc::origin::GATEWAY_ANSWER_DEADLINE_HEADER;
use rtdb_database::feeds::{AdapterReadDelivery, AdapterReadGrant};
use rtdb_database::{
    attached::LocalCatalog,
    serving::{ServingAttachment, ServingCatalog, check_attachment},
};
use rtdb_effects::{Monotonic, WallClock};
use rtdb_typed::read::ReadReport;
use rtdb_value::{cell::Cell, coord::{Cut, DatabaseId}, error::Anomaly, labels::DecisionVisibility};
use rtdb_wire::grpc::pool::{FAMILY_RELAY_FEATURE, OWNER_RELAY_FEATURE};
use tonic::{
    Request, Response, Status, Streaming,
    body::Body,
    metadata::MetadataMap,
    server::{Grpc, NamedService, ServerStreamingService, StreamingService, UnaryService},
    transport::Channel,
};
use tonic_prost::ProstCodec;
use tower::Service;

use super::adapter::{AdapterIngress, Call, FeedPort, FollowerFanout, PublicationTarget, ReadCall, ReadIndexRouting, ReaderTarget, Reading, WriteCall, WriterPurpose, WriterTarget, publication_target};
use super::decode::{DecodedChangesOpen, DecodedSealedChanges, DecodedEraseStatus, DecodedHandoff, DecodedPinFeed, DecodedRaiseFloor, DecodedRead, DecodedReadIndex, DecodedReleaseFeedPin, ReadCodec, ReadFrame, CheckedRequestCodec, require_read_request_budget};
use rtdb_adapter_api::typed::ReadAt;

/// The largest request or reply message the service decodes or encodes.
pub const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;
const REQUIRE_FEATURES: &str = "x-rtdb-require";
const READ_INDEX_HEADER: &str = "x-rtdb-read-index-bin";
const READ_INDEX_COVERING_HEADER: &str = "x-rtdb-read-index-covering-bin";

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;
type Replies<T> = BoxStream<'static, Result<T, Status>>;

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
    /// The listener admission's chain admission, which admits each change-feed interest's own chain; absent, the
    /// listener admits no capability chain.
    chains: Option<ChainAdmission>,
}

/// The passive tonic service of `rtdb.data.v1.Data`. The listener serves it only behind its admission
/// ([`rtdb_grpc::admission::AdmissionLayer::admit`]).
#[derive(Clone)]
pub struct DataService(Arc<Inner>);

impl DataService {
    /// `chains` is the listener admission's ([`rtdb_grpc::admission::AdmissionLayer::chains`]).
    pub fn new<A: ServingAttachment>(
        catalog: Arc<LocalCatalog<A>>,
        monotonic: Arc<dyn Monotonic>,
        wall: Arc<dyn WallClock>,
        routes: DataRoutes,
        chains: Option<ChainAdmission>,
    ) -> Self {
        Self(Arc::new(Inner { catalog, monotonic, wall, routes, chains }))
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
            | data_paths::ERASE_STATUS | data_paths::PIN_FEED | data_paths::RELEASE_FEED_PIN
            | data_paths::HANDOFF | data_paths::RAISE_FLOOR | data_paths::READ_INDEX | data_paths::SWAP_FENCE_LINEAGE
            | data_paths::RECOVER_ESCROW_RECEIPT | data_paths::READ_ESCROW_CHARGE => Some(Route::Writer),
            data_paths::READ | data_paths::FAMILY_SCAN | data_paths::PLACE | data_paths::PLACE_CENSUS | data_paths::READ_FENCES
            | data_paths::OWNER_COUNTER_PAGE | data_paths::READ_GLOBAL_GENERATIONS | data_paths::SUBSCRIBE_GLOBAL_CHANGES
            | data_paths::WATCH_INDEX_COVERAGE | data_paths::LOOKUP_REACTION_LANE => Some(Route::Read),
            data_paths::SEALED_READ | data_paths::PENDING_ROW_DUES
            | data_paths::RETAINED_FOOTPRINT | data_paths::RESTORABLE_FLOORS | data_paths::RETAINED_FLOOR | data_paths::LOGICAL_CENSUS
            | data_paths::CAPABILITIES | data_paths::LIST_FENCE_ENROLLMENTS => Some(Route::Ordinary),
            data_paths::CHANGES => Some(Route::OwnerChanges),
            data_paths::SEALED_CHANGES => Some(Route::OwnerSealedChanges),
            _ => None,
        }
    }

    fn refusal(status: Status) -> Status {
        status_from_external(status, RefusalEffect::NotApplied)
    }
}

/// Holds a pool writer in place for the call.
struct Held {
    _ingress: Option<Box<dyn Send + Sync>>,
}

/// Where an admitted writer call, or a change feed (`C`, a read call), runs.
enum Placed<C = WriteCall> {
    /// On this node's catalog attachment, bound to the call.
    Here(C, Held),
    /// On the writer's node, over the peer relay.
    Peer(rtdb_net::NetStream),
}

fn pre(error: Anomaly) -> Status {
    crate::protocol::status::status_from_anomaly(error, RefusalEffect::NotApplied)
}

/// Charges a request's bytes, `expansion` times over, to the call's memory scope for as long as the reservation lives.
fn charge(memory: &Arc<MemoryBudget>, bytes: usize, expansion: usize) -> Result<Arc<MemoryReservation>, Status> {
    memory.reserve(bytes.saturating_mul(expansion).saturating_add(512)).map_err(pre)
}

/// Runs `work` until the call is cancelled.
async fn run<T>(admitted: &Admitted, work: impl Future<Output = T>, effect: RefusalEffect) -> Result<T, Status> {
    admitted.cancellation().run_until_cancelled(work).await.ok_or_else(|| cancelled_status(effect))
}

async fn next<T>(
    admitted: &Admitted, replies: &mut (impl Stream<Item = Result<T, Status>> + Unpin), effect: RefusalEffect,
) -> Result<Option<T>, Status> {
    run(admitted, replies.next(), effect).await?
        .transpose()
        .map_err(|error| status_from_external(error, effect))
}

/// The custody delivery grant of the page a read is about to hand off; a read with no delivery fence is refused.
async fn read_grant(admitted: &Admitted, view: &dyn AdapterReadDelivery) -> Result<AdapterReadGrant, Status> {
    let grant = run(admitted, view.grant(admitted.cancellation()), RefusalEffect::NotApplied).await?.map_err(pre)?;
    if !grant.is_bounded() {
        return Err(unavailable_status("The adapter read has no delivery fence", RefusalEffect::NotApplied));
    }
    Ok(grant)
}

/// Hands a page to the connection's answer egress under its custody grant and, on a routed call, the routed cutoff.
fn handoff(egress: &ConnectionEgress, grant: DeliveryGrant, cutoff: Option<DeliveryCutoff>) -> Result<(), Status> {
    egress.admit(grant, cutoff).map_err(pre)
}

fn listener_supports_feature(feature: &str, owner_feeds: bool, family_subjects: bool, owner_counters: bool) -> bool {
    match feature {
        OWNER_RELAY_FEATURE => owner_feeds,
        rtdb_typed::owner_counter::FEATURE => owner_counters,
        FAMILY_RELAY_FEATURE | family_subjects::FEATURE | "typed.unit-binding-adoption" | "typed.unit-binding-lineage" => family_subjects,
        _ => true,
    }
}

fn advertised_capabilities(owner_feeds: bool, family_subjects: bool, owner_counters: bool) -> proto::Capabilities {
    let mut reply = verbs::capabilities();
    reply.features.retain(|name| listener_supports_feature(name, owner_feeds, family_subjects, owner_counters));
    reply
}

fn require_features(metadata: &MetadataMap, owner_feeds: bool, family_subjects: bool, owner_counters: bool) -> Result<(), Status> {
    for value in metadata.get_all(REQUIRE_FEATURES).iter() {
        let names = value.to_str().map_err(|_| invalid_request_status("invalid x-rtdb-require metadata"))?;
        for name in names.split(',').map(str::trim).filter(|name| !name.is_empty()) {
            if !listener_supports_feature(name, owner_feeds, family_subjects, owner_counters)
                || !verbs::data_features().iter().any(|feature| feature == name)
            {
                let message = "A required Data feature is unavailable";
                let refusal = proto::Refusal::new(
                    Reason::Unsupported(proto::refusal::Unsupported { feature: name.into() }),
                    RefusalEffect::NotApplied,
                );
                let status = crate::protocol::status::status_with_metadata(
                    tonic::Code::FailedPrecondition, message, refusal, MetadataMap::new(),
                );
                use rtdb_wire::error::v1::{Error, ErrorDiagnostics, ErrorKind, OutcomeEffect};
                let detail = Error {
                    kind: ErrorKind::Unsupported.into(),
                    message: message.into(),
                    feature: Some(name.into()),
                    diagnostics: Some(ErrorDiagnostics { effect: OutcomeEffect::NotApplied.into(), ..Default::default() }),
                    ..Default::default()
                };
                return Err(rtdb_wire::grpc::with_error_detail(status, detail));
            }
        }
    }
    Ok(())
}

/// The request `message` relayed to the writer's node, under the caller's own credentials.
fn relayed<T>(metadata: &MetadataMap, message: T) -> Request<T> {
    let mut request = Request::new(message);
    for header in ["authorization", rtdb_auth::CAPABILITY_CHAIN_HEADER] {
        if let Some(value) = metadata.get(header) {
            request.metadata_mut().insert(header, value.clone());
        }
    }
    for value in metadata.get_all(REQUIRE_FEATURES).iter() {
        request.metadata_mut().append(REQUIRE_FEATURES, value.clone());
    }
    request
}

/// The query admission charges the request without its observational flag.
fn read_request_bytes(request: &mut proto::ReadRequest) -> usize {
    let report_work = std::mem::take(&mut request.report_work);
    let bytes = request.encoded_len();
    request.report_work = report_work;
    bytes
}

fn relayed_reply<T>(reply: Result<Result<Response<T>, Status>, Status>) -> Result<Response<T>, Status> {
    reply?.map_err(|error| status_from_external(error, RefusalEffect::MayHaveApplied))
}

fn relay_read_deadline() -> Status {
    unavailable_status("The peer answer has no live delivery deadline", RefusalEffect::NotApplied)
}

fn read_index_refusal(reason: Reason) -> Status {
    status_from_refusal(proto::Refusal::new(reason, RefusalEffect::NotApplied), "The writer refused the read index")
}

#[derive(Debug, PartialEq)]
struct CertifiedCut {
    basis: Cut,
    covering_seal: Option<proto::SealEvidence>,
}

fn peer_read_index(relayed: bool, metadata: &MetadataMap, request: &DecodedRead) -> Result<Option<CertifiedCut>, Status> {
    let values = metadata.get_all_bin(READ_INDEX_HEADER);
    let mut values = values.iter();
    let covers = metadata.get_all_bin(READ_INDEX_COVERING_HEADER);
    let mut covers = covers.iter();
    let covering = covers.next();
    let Some(value) = values.next() else {
        if covering.is_some() {
            return Err(invalid_request_status("A covering seal requires its peer read index"));
        }
        return Ok(None);
    };
    if !relayed {
        return Err(forbidden_status("A read index requires a pool peer relay"));
    }
    if values.next().is_some() || request.at != ReadAt::Head || request.describes {
        return Err(invalid_request_status("A certified head read carries one peer read index"));
    }
    if covers.next().is_some() || covering.is_some() && request.seal != Some(proto::SealKind::Covering) {
        return Err(invalid_request_status("A peer read index carries at most its requested covering seal"));
    }
    let bytes = value.to_bytes().map_err(|_| invalid_request_status("Invalid peer read index"))?;
    let basis = Cut::from_bytes(&bytes).map_err(pre)?;
    let covering_seal = covering.map(|value| {
        let bytes = value.to_bytes().map_err(|_| invalid_request_status("Invalid read index covering seal"))?;
        proto::SealEvidence::decode(bytes).map_err(|_| invalid_request_status("Invalid read index covering seal"))
    }).transpose()?;
    Ok(Some(CertifiedCut { basis, covering_seal }))
}

fn require_owner_scope(cross_pool: bool, scoped: bool) -> Result<(), Status> {
    if cross_pool && !scoped {
        return Err(forbidden_status("A cross-pool request requires an owner scope"));
    }
    Ok(())
}

fn owner_feed_refusal(reason: Reason, explanation: &str) -> Status {
    status_from_refusal(proto::Refusal::new(reason, RefusalEffect::NotApplied), explanation)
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
        matches!(&self.0.routes, DataRoutes::Pool(routes) if routes.heads.supports_owner_counters())
    }

    fn require_features(&self, metadata: &MetadataMap) -> Result<(), Status> {
        require_features(metadata, self.supports_owner_feeds(), self.family_member_routing().is_some(), self.supports_owner_counters())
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
        let covering_seal = if request.want_covering_seal {
            run(admitted, reading.covering_seal(), RefusalEffect::NotApplied).await?
        } else {
            None
        };
        self.check_read(admitted, reading.database())?;
        let fanout = routing.count_certified(database, self.0.monotonic.now());
        Ok(proto::ReadIndexReply {
            cut: Some(proto::Cut { database_id: to_wire(database), position: index.position(), time_micros: None }),
            followers: fanout.width.get(),
            ticket: fanout.ticket,
            covering_seal,
        })
    }

    async fn read_index(&self, request: Request<proto::ReadIndexRequest>) -> Result<Response<proto::ReadIndexReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        if !admitted.origin().relayed {
            return Err(forbidden_status("A read index requires a pool peer relay"));
        }
        let routing = self.read_indexes().ok_or_else(|| forbidden_status("This process certifies no pool read index"))?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 1)?;
        let request = DecodedReadIndex::try_from(body)?;
        let Placed::Here(reading, _held) = self.at_writer(&admitted, &request.name, request.writer_epoch).await? else {
            return Err(unavailable_status("The certifying writer is no longer here", RefusalEffect::NotApplied));
        };
        Ok(Response::new(self.certify_here(&admitted, &reading, &request, routing).await?))
    }

    async fn place(&self, request: Request<proto::PlaceRequest>) -> Result<Response<proto::PlaceReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let encoded_bytes = body.encoded_len();
        require_read_request_budget(encoded_bytes)?;
        let _charged = charge(admitted.memory(), encoded_bytes, 1)?;
        let table = rtdb_adapter_api::typed::table(body.table.as_ref())?;
        let visibility = admitted.principal().decision_visibility(&body.database);
        let right = place_right(&table, &body.key, &visibility);
        let (call, _held) = match self.writer(&admitted, &body.database, None, right, WriterPurpose::Serving).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = self.relay(peer).await?;
                return relayed_reply(run(&admitted, client.place(relayed(&metadata, body)), RefusalEffect::NotApplied).await);
            }
        };
        let refused = |reason| status_from_refusal(proto::Refusal::new(reason, RefusalEffect::NotApplied), "Place refused");
        if let Some(requested) = &body.database_id {
            crate::protocol::database::admit(call.database_id(), requested).map_err(refused)?;
        }
        let (cell, owner_hint) = run(&admitted, call.place_row(&table, &body.key), RefusalEffect::NotApplied).await?.map_err(refused)?;
        self.check(&admitted, call.database(), RefusalEffect::NotApplied)?;
        Ok(Response::new(place_reply(cell, owner_hint)))
    }

    async fn place_census(&self, request: Request<proto::PlaceCensusRequest>) -> Result<Response<proto::PlaceCensusReply>, Status> {
        let report = ReadReport::default();
        self.place_census_with_report(request, &report).await.map_err(|error| read_status(error, &report, self.cut_verifier()))
    }

    async fn place_census_with_report(
        &self, request: Request<proto::PlaceCensusRequest>, report: &ReadReport,
    ) -> Result<Response<proto::PlaceCensusReply>, Status> {
        use rtdb_typed::place_census::{Next, ObservedPage, Start};
        use proto::{place_census_reply, place_census_request};

        self.require_features(request.metadata())?;
        let egress = rtdb_grpc::router::require_egress::<Arc<ConnectionEgress>>(request.extensions())?.clone();
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let encoded_bytes = body.encoded_len();
        require_read_request_budget(encoded_bytes)?;
        let _charged = charge(admitted.memory(), encoded_bytes, 2)?;
        if body.writer_epoch.is_none() {
            return Err(forbidden_status("A place census requires the database's writer epoch"));
        }
        let (call, _held) = match self.at_writer(&admitted, &body.database, body.writer_epoch).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = self.relay(peer).await?;
                let mut request = relayed(&metadata, body);
                request.metadata_mut().insert(GATEWAY_ANSWER_DEADLINE_HEADER, tonic::metadata::MetadataValue::from_static("forward"));
                let mut reply = relayed_reply(run(&admitted, client.place_census(request), RefusalEffect::NotApplied).await)?;
                observe_wire_edep(report, reply.get_ref().edep_evidence.as_ref(), None, self.cut_verifier())?;
                let wire = reply.metadata().get(GATEWAY_ANSWER_DEADLINE_HEADER).ok_or_else(relay_read_deadline)?;
                let serving_deadline = wire.to_str().ok().and_then(|value| value.parse().ok())
                    .and_then(|until| DeliveryCutoff::from_wire_nanos(until, Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall)))
                    .ok_or_else(relay_read_deadline)?;
                egress.restrict(serving_deadline).map_err(|_| relay_read_deadline())?;
                if !admitted.routed_delivery() { reply.metadata_mut().remove(GATEWAY_ANSWER_DEADLINE_HEADER); }
                return Ok(reply);
            }
        };
        let refused = |reason| status_from_refusal(proto::Refusal::new(reason, RefusalEffect::NotApplied), "Place census refused");
        let database = call.database_id();
        crate::protocol::database::admit(database, &body.database_id).map_err(refused)?;
        let limit = std::num::NonZeroUsize::new(body.limit as usize).filter(|limit| limit.get() <= rtdb_index::occupancy::MAX_PAGE_PLACES)
            .ok_or_else(|| invalid_request_status("Place census limit must be from 1 to 256"))?;
        let table = rtdb_adapter_api::typed::table(body.table.as_ref())?;
        let start = match body.start {
            None => Start::Head,
            Some(place_census_request::Start::At(at)) => Start::At(at),
            Some(place_census_request::Start::Continuation(token)) => Start::Resume(token.to_vec()),
        };
        let (ObservedPage { page, custody_edep, placed }, delivery) = run(&admitted, call.place_census(table, start, limit, body.pin_id, report), RefusalEffect::NotApplied)
            .await?.map_err(refused)?;
        let grant = read_grant(&admitted, delivery.as_ref()).await?;
        self.check_read(&admitted, call.database())?;
        let (next, range_witness) = match page.next {
            Next::Continuation(token) => (Some(place_census_reply::Next::Continuation(token.into())), None),
            Next::Witness(seal) => (Some(place_census_reply::Next::Witness(seal.into())), None),
            Next::HeldRange { continuation, witness } => {
                (continuation.map(|token| place_census_reply::Next::Continuation(token.into())), Some(witness.into()))
            }
        };
        let mut reply = Response::new(proto::PlaceCensusReply {
            cut: Some(proto::Cut { database_id: to_wire(database), position: page.cut.basis.position(), time_micros: Some(page.cut.system_time.0) }),
            places: page.places.into_iter().map(Into::into).collect(), next,
            range_witness,
            edep_evidence: edep::encode(custody_edep, edep::Opening::from_placed(placed), self.cut_verifier()).map_err(member_edep_status)?,
        });
        let cutoff = if admitted.routed_delivery() {
            let cutoff = routed_answer_cutoff(grant.transport().transport_deadline(), true,
                Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall)).ok_or_else(relay_read_deadline)?;
            let wire = cutoff.wire_nanos().ok_or_else(relay_read_deadline)?.to_string().parse().map_err(|_| relay_read_deadline())?;
            reply.metadata_mut().insert(GATEWAY_ANSWER_DEADLINE_HEADER, wire);
            Some(cutoff)
        } else { None };
        handoff(&egress, grant.into_transport(), cutoff)?;
        Ok(reply)
    }

    async fn obtain_read_index(
        &self, admitted: &Admitted, request: DecodedReadIndex, metadata: &MetadataMap, routing: &dyn ReadIndexRouting,
    ) -> Result<(CertifiedCut, FollowerFanout), Status> {
        let certificate = match self.at_writer(admitted, &request.name, request.writer_epoch).await? {
            Placed::Here(reading, _held) => self.certify_here(admitted, &reading, &request, routing).await?,
            Placed::Peer(peer) => {
                let mut client = self.relay(peer).await?;
                run(admitted, client.read_index(relayed(metadata, request.to_wire())), RefusalEffect::NotApplied).await?
                    .map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?.into_inner()
            }
        };
        let cut = certificate.cut.and_then(|cut| {
            let database_id = cut.database_id.as_ref().try_into().ok()?;
            Some(Cut::new(database_id, cut.position))
        }).ok_or_else(|| internal_status("Missing or invalid read index cut", RefusalEffect::NotApplied))?;
        request.require_database(DatabaseId(cut.database_id())).map_err(read_index_refusal)?;
        let width = std::num::NonZeroU32::new(certificate.followers)
            .ok_or_else(|| internal_status("Missing read index follower width", RefusalEffect::NotApplied))?;
        Ok((CertifiedCut { basis: cut, covering_seal: certificate.covering_seal }, FollowerFanout { width, ticket: certificate.ticket }))
    }

    async fn certified_reader(&self, admitted: &Admitted, request: &DecodedRead, index: CertifiedCut) -> Result<(ReadCall, Held), Status> {
        let CertifiedCut { basis, covering_seal } = index;
        self.admit(admitted, &request.name, Right::Read)?;
        let ingress = self.ingress().ok_or_else(|| forbidden_status("This process serves no pool replicas"))?;
        let read = rtdb_database::ReplicaRead::from_read_index(basis);
        let target = ingress.reader(&request.name, admitted.principal(), admitted.origin(), read).await.map_err(pre)?;
        let ReaderTarget::Replica(attachment) = target else {
            return Err(unavailable_status("The certified follower did not admit the read", RefusalEffect::NotApplied));
        };
        crate::protocol::database::admit(DatabaseId(attachment.database_id()), &basis.database_id()).map_err(read_index_refusal)?;
        let binding = Reading::Replica { attachment, read, name: request.name.clone(), covering_seal };
        let call = self.unbound(admitted, request.writer_epoch).bind(binding, Right::Read).map_err(pre)?;
        Ok((call, Held { _ingress: None }))
    }

    /// The call, not yet bound to a database, under the admitted principal and the request's writer epoch.
    fn unbound(&self, admitted: &Admitted, writer_epoch: Option<u64>) -> Call<()> {
        Call::unbound(
            Arc::clone(&self.0.monotonic),
            Arc::clone(&self.0.wall),
            Arc::clone(admitted.principal()),
            admitted.cancellation().clone(),
            writer_epoch,
            self.cut_verifier(),
        )
    }

    /// The installed placed cut verifier, through the pool heads it is installed in; a catalog-only listener has none, as its
    /// change feed port.
    fn cut_verifier(&self) -> Option<&'static dyn CutVerifier> {
        match &self.0.routes {
            DataRoutes::Pool(pool) => pool.heads.cut_verifier(),
            DataRoutes::Catalog => None,
        }
    }

    /// Opens a data client over the peer relay to the writer's node.
    async fn relay(&self, peer: rtdb_net::NetStream) -> Result<DataClient<Channel>, Status> {
        use hyper_util::rt::TokioIo;
        use tonic::transport::Endpoint;

        let connector = std::sync::Mutex::new(Some(peer));
        let channel = Endpoint::from_static("http://data-relay")
            .connect_with_connector(tower::service_fn(move |_| {
                let peer = connector.lock().expect("relay connector lock").take();
                std::future::ready(peer.map(TokioIo::new).ok_or_else(|| std::io::Error::other("The relay closed")))
            }))
            .await
            .map_err(|_| unavailable_status("The writer relay did not connect", RefusalEffect::NotApplied))?;
        Ok(DataClient::new(channel).with_cut_verifier(self.cut_verifier())
            .max_decoding_message_size(MAX_MESSAGE_BYTES).max_encoding_message_size(MAX_MESSAGE_BYTES))
    }

    /// Admits a database-routed call needing `needed` on the database named `name`: a capability must grant the right,
    /// and configured access must authorize it on the name (and, served from this node's catalog, read it). Through
    /// pool ingress the request must name its database and a capability must be of this pool.
    fn admit(&self, admitted: &Admitted, name: &str, needed: Right) -> Result<(), Status> {
        let principal = admitted.principal();
        match principal.capability() {
            Some(capability) => {
                if !capability.rights().contains(needed) {
                    return Err(forbidden_status(match needed {
                        Right::Read => "The capability does not grant read access",
                        Right::HandoffWriter => "The capability does not grant writer handoff",
                        Right::EscrowHold => "The capability does not grant escrow holding",
                        _ => "The capability does not grant write access",
                    }));
                }
            }
            None if needed == Right::EscrowHold => {
                return Err(forbidden_status("Escrow holding requires a signed database capability"));
            }
            None => {
                principal.authorize_right(name, needed).map_err(pre)?;
                if self.ingress().is_none() && needed != Right::Read {
                    principal.authorize_right(name, Right::Read).map_err(pre)?;
                }
            }
        }
        if let Some(ingress) = self.ingress() {
            if name.is_empty() {
                return Err(invalid_request_status("A pool data request requires its database field"));
            }
            if principal.capability().is_some_and(|capability| capability.pool().as_str() != ingress.pool()) {
                return Err(forbidden_status("The capability names another pool"));
            }
        }
        Ok(())
    }

    /// The database this node's catalog serves under `name`, held for the call and checked attached.
    fn attachment(&self, admitted: &Admitted, name: &str, ingress: Option<Box<dyn Send + Sync>>) -> Result<(Arc<dyn ServingAttachment>, Held), Status> {
        // A name with no open database here was dropped or moved: the caller re-resolves it (SPEC §9.2).
        let database = self.0.catalog.serving(name)
            .map_err(|_| pre(Anomaly::gone(format!("No open database is named {name} here"))))?;
        let held = Held { _ingress: ingress };
        self.check(admitted, &database, RefusalEffect::NotApplied)?;
        Ok((database, held))
    }

    /// The call still serves `database`: its principal is still provisioned on it, a capability is unexpired, the call
    /// is live, and the catalog still attaches it.
    fn check(&self, admitted: &Admitted, database: &Arc<dyn ServingAttachment>, effect: RefusalEffect) -> Result<(), Status> {
        check_attachment(
            database.as_ref(), admitted.principal().user_id(), || {
                if let Some(capability) = admitted.principal().capability() {
                    capability.check(self.0.wall.now())?;
                }
                Ok(())
            },
            admitted.cancellation(), || self.0.catalog.require_current(database),
        )
            .map_err(|error| status_from_anomaly(error, effect))
    }

    fn check_read(&self, admitted: &Admitted, database: &Reading) -> Result<(), Status> {
        match database.catalog() {
            Some(database) => self.check(admitted, database, RefusalEffect::NotApplied),
            None => Ok(()),
        }
    }

    async fn check_certified_delivery(&self, admitted: &Admitted, database: &Reading) -> Result<(), Status> {
        if let Reading::Replica { read, name, .. } = database
            && let rtdb_database::ReplicaCut::Certified(basis) = read.cut()
        {
            let ingress = self.ingress().ok_or_else(|| forbidden_status("This process serves no pool replicas"))?;
            ingress.recheck_certified_read(name, DatabaseId(basis.database_id()), admitted.principal()).await.map_err(pre)?;
        }
        Ok(())
    }

    /// Routes a caller-bounded read or a read using the writer's catalog path.
    /// Through pool ingress, a caller-bounded read may use a followed handle here or be relayed to a follower.
    async fn reader(&self, admitted: &Admitted, request: &DecodedRead) -> Result<Placed<ReadCall>, Status> {
        let name = &request.name;
        let at = request.at;
        let ReadConsistency::Bounded(read) = ReadConsistency::of(request.writer_epoch, at.exact(), at.at_least()) else {
            return self.at_writer(admitted, name, request.writer_epoch).await;
        };
        self.admit(admitted, name, Right::Read)?;
        let (database, held) = match self.ingress() {
            Some(ingress) => match ingress.reader(name, admitted.principal(), admitted.origin(), read).await.map_err(pre)? {
                ReaderTarget::Replica(attachment) => (
                    Reading::Replica { attachment, read, name: name.clone(), covering_seal: None }, Held { _ingress: None },
                ),
                ReaderTarget::Peer(peer) => return Ok(Placed::Peer(peer)),
            },
            None => {
                let (database, held) = self.attachment(admitted, name, None)?;
                (Reading::Catalog(database), held)
            }
        };
        let call = self.unbound(admitted, request.writer_epoch).bind(database, Right::Read).map_err(pre)?;
        Ok(Placed::Here(call, held))
    }

    /// Where a writer call runs: through pool ingress, on the writer's node (this one, or relayed), woken for `purpose`;
    /// otherwise on this node's catalog attachment.
    async fn writer(
        &self, admitted: &Admitted, name: &str, writer_epoch: Option<u64>, needed: Right, purpose: WriterPurpose,
    ) -> Result<Placed<WriteCall>, Status> {
        self.admit(admitted, name, needed)?;
        let (database, held) = match self.ingress() {
            Some(ingress) => match ingress.writer(name, admitted.principal(), admitted.origin(), purpose).await.map_err(pre)? {
                WriterTarget::Local { catalog, hold } => self.attachment(admitted, &catalog, Some(hold))?,
                WriterTarget::Peer(peer) => return Ok(Placed::Peer(peer)),
            },
            None => self.attachment(admitted, name, None)?,
        };
        let call = self.unbound(admitted, writer_epoch).bind(database, needed).map_err(pre)?;
        Ok(Placed::Here(call, held))
    }

    /// The directory backend bound to the call's principal and writer epoch.
    fn heads(&self, admitted: &Admitted, writer_epoch: Option<u64>) -> Result<BoundHeads, Status> {
        match &self.0.routes {
            DataRoutes::Pool(pool) => Ok(pool.heads.bind(Arc::clone(admitted.principal()), writer_epoch)),
            DataRoutes::Catalog => Err(unsupported_status("data.directory", "Data directory reads are not served on this listener")),
        }
    }

    async fn read(&self, request: Request<proto::ReadRequest>) -> Result<Response<Replies<proto::ReadReply>>, Status> {
        let report = ReadReport::from(request.get_ref().report_work);
        let replies = self.read_with_report(request, &report).await.map_err(|error| read_status(error, &report, self.cut_verifier()))?;
        let verifier = self.cut_verifier();
        Ok(replies.map(|replies| -> Replies<proto::ReadReply> {
            Box::pin(replies.map(move |reply| reply.map_err(|error| read_status(error, &report, verifier))))
        }))
    }

    async fn read_with_report(
        &self, request: Request<proto::ReadRequest>, report: &ReadReport,
    ) -> Result<Response<Replies<proto::ReadReply>>, Status> {
        self.require_features(request.metadata())?;
        let egress = rtdb_grpc::router::require_egress::<Arc<ConnectionEgress>>(request.extensions())?.clone();
        let admitted = Admitted::of(&request)?;
        let (request_metadata, _, mut body) = request.into_parts();
        body.check_bytes(body.encoded_len())?;
        let resume_bytes = body.resume_bytes();
        let query_bytes = read_request_bytes(&mut body) - resume_bytes;
        let charged = charge(admitted.memory(), 32 * query_bytes + 4 * resume_bytes, 1)?;
        if body.queries.iter().any(|query| matches!(query.shape, Some(proto::query::Shape::FamilySubjects(_)))) {
            return run(&admitted, self.family_subject_read(admitted.clone(), request_metadata, body, egress, charged, report, None),
                RefusalEffect::NotApplied).await?;
        }
        let mut request = DecodedRead::try_from(&body)?;
        request.work = report.clone();
        let read_index = peer_read_index(admitted.origin().relayed, &request_metadata, &request)?;
        let speculative = request.at == ReadAt::Speculative;
        let (reading, held) = if speculative || request.describes {
            let purpose = if speculative { WriterPurpose::Speculative } else { WriterPurpose::Serving };
            match self.at_writer_for(&admitted, &request.name, request.writer_epoch, purpose).await? {
                Placed::Here(reading, held) => (reading, held),
                Placed::Peer(peer) => return self.relay_read(admitted, &egress, peer, request_metadata, body, None, report.clone()).await,
            }
        } else if let Some(index) = read_index {
            self.certified_reader(&admitted, &request, index).await?
        } else if request.at == ReadAt::Head && let Some(routing) = self.read_indexes() {
            if admitted.origin().relayed {
                return Err(forbidden_status("A relayed head read requires its writer's read index"));
            }
            let ask = DecodedReadIndex {
                name: request.name.clone(), database: request.database, writer_epoch: request.writer_epoch,
                want_covering_seal: request.seal == Some(proto::SealKind::Covering),
            };
            let (index, fanout) = self.obtain_read_index(&admitted, ask, &request_metadata, routing).await?;
            let follower = routing.certified_follower(DatabaseId(index.basis.database_id()), fanout, admitted.origin()).await.map_err(pre)?;
            return self.relay_read(admitted, &egress, follower, request_metadata, body, Some(index), report.clone()).await;
        } else {
            match self.reader(&admitted, &request).await? {
                Placed::Here(reading, held) => (reading, held),
                Placed::Peer(peer) => return self.relay_read(admitted, &egress, peer, request_metadata, body, None, report.clone()).await,
            }
        };
        let database = reading.database().clone();
        let bound = reading.database_id();
        // The verb yields one checked page per reply. Its custody view goes to the same reply.
        let delivery = Arc::new(Mutex::new(None));
        let published_delivery = Arc::clone(&delivery);
        let scoped = reading.writer_epoch.is_some();
        let reading = Arc::new(reading);
        let mut replies = Box::pin(verbs::read(
            bound,
            move |request| async move {
                let read = reading.checked_read(request).await?;
                let view = read.delivery;
                // Only a page that passed its final scope check publishes the view that fences its delivery.
                let chunks = read.chunks.inspect(move |page| {
                    if page.is_ok() {
                        *published_delivery.lock().unwrap() = Some(Arc::clone(&view));
                    }
                });
                Ok(Box::pin(chunks) as ReadStream)
            },
            request, self.cut_verifier(),
        )?);
        let first = next(&admitted, &mut replies, RefusalEffect::NotApplied).await?
            .ok_or_else(|| internal_status("Missing adapter read reply", RefusalEffect::NotApplied))?;
        let first_view = delivery.lock().unwrap().take();
        let (cutoff, first_grant) = match &first_view {
            Some(view) => {
                let grant = read_grant(&admitted, view.as_ref()).await?;
                let cutoff = admitted.routed_delivery().then(|| routed_answer_cutoff(
                    grant.transport().transport_deadline(), true, Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall),
                )).flatten();
                (cutoff, Some(grant))
            }
            None if matches!(&first.outcome, Some(proto::read_reply::Outcome::Refusal(_))) => {
                let cutoff = admitted.routed_delivery().then(|| DeliveryCutoff::answer_window(
                    Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall),
                ));
                (cutoff, None)
            }
            None => (None, None),
        };
        let mut metadata = MetadataMap::new();
        if let Some(cutoff) = &cutoff {
            let wire = cutoff.wire_nanos()
                .ok_or_else(|| unavailable_status("The answer deadline cannot be routed", RefusalEffect::NotApplied))?;
            let wire = wire.to_string().parse().map_err(|_| internal_status("Invalid answer deadline", RefusalEffect::NotApplied))?;
            metadata.insert(GATEWAY_ANSWER_DEADLINE_HEADER, wire);
        }
        let service = self.clone();
        let replies: Replies<proto::ReadReply> = Box::pin(async_stream::try_stream! {
            let _held = (held, charged);
            if first_grant.is_some() || !scoped {
                service.check_certified_delivery(&admitted, &database).await?;
                service.check_read(&admitted, &database)?;
            }
            if let Some(grant) = first_grant {
                handoff(&egress, grant.into_transport(), cutoff.clone())?;
            }
            yield first;
            while let Some(reply) = next(&admitted, &mut replies, RefusalEffect::NotApplied).await? {
                service.check_certified_delivery(&admitted, &database).await?;
                let view = delivery.lock().unwrap().take();
                if let Some(view) = view {
                    let grant = read_grant(&admitted, view.as_ref()).await?;
                    service.check_read(&admitted, &database)?;
                    handoff(&egress, grant.into_transport(), cutoff.clone())?;
                }
                yield reply;
            }
        });
        let mut response = Response::new(replies);
        *response.metadata_mut() = metadata;
        Ok(response)
    }

    /// Where a change feed or a linearizable read runs: where the database's writer applies, so a feed's head advances
    /// with each commit and a head read sees every commit acknowledged before it. Through pool ingress that is the
    /// writer's node, this one (woken for serving) or relayed; otherwise this node's catalog attachment. The caller's
    /// credentials must grant Read on the database: a feed's opener authorises only that, and is bound under no writer
    /// epoch; a read is bound under its own. The call holds its database while open. No replica serves it.
    async fn at_writer(&self, admitted: &Admitted, name: &str, writer_epoch: Option<u64>) -> Result<Placed<ReadCall>, Status> {
        self.at_writer_for(admitted, name, writer_epoch, WriterPurpose::Serving).await
    }

    async fn at_writer_for(
        &self, admitted: &Admitted, name: &str, writer_epoch: Option<u64>, purpose: WriterPurpose,
    ) -> Result<Placed<ReadCall>, Status> {
        self.admit(admitted, name, Right::Read)?;
        let (database, held) = match self.ingress() {
            Some(ingress) => match ingress.writer(name, admitted.principal(), admitted.origin(), purpose).await.map_err(pre)? {
                WriterTarget::Local { catalog, hold } => self.attachment(admitted, &catalog, Some(hold))?,
                WriterTarget::Peer(peer) => return Ok(Placed::Peer(peer)),
            },
            None => self.attachment(admitted, name, None)?,
        };
        let call = self.unbound(admitted, writer_epoch).bind(Reading::Catalog(database), Right::Read).map_err(pre)?;
        Ok(Placed::Here(call, held))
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
        let origin = admitted.origin();
        let (metadata, _, mut commands) = request.into_parts();
        let Some(first) = run(&admitted, commands.message(), RefusalEffect::NotApplied).await?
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
        if open.owner_scope.is_none() && open.cursor_pin_id.is_some() {
            self.admit(&admitted, &open.database, Right::Write)?;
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
            let commands = commands.map(|command| command.map_err(|error| status_from_external(error, RefusalEffect::NotApplied)));
            let memory = verbs::change_feed_memory(admitted.memory());
            let mut replies = verbs::change_feed(open.database, open, Arc::new(port), commands, memory);
            let replies: Replies<proto::ChangesReply> = Box::pin(async_stream::try_stream! {
                while let Some(reply) = next(&admitted, &mut replies, RefusalEffect::NotApplied).await? {
                    let _charged = charge(admitted.memory(), reply.encoded_len(), 1)?;
                    yield reply;
                }
            });
            return Ok(Response::new(replies));
        }
        let (call, held) = match self.at_writer(&admitted, &open.name, None).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => return self.relay_changes(admitted, peer, metadata, first, commands).await,
        };
        let pool = self.ingress().map(|ingress| ingress.pool().to_owned());
        let floors = match &self.0.routes {
            DataRoutes::Pool(routes) => Some((Arc::clone(&routes.heads), to_wire(open.database))),
            DataRoutes::Catalog => None,
        };
        let mut port = FeedPort::new(call, self.0.chains.clone(), admitted.origin(), pool, floors);
        let bound = port.database_id();
        if let Some(id) = open.pin_id {
            crate::protocol::database::admit(bound, &open.database.0)
                .map_err(|reason| owner_feed_refusal(reason, "Changes pin refused"))?;
            run(&admitted, port.bind_history_pin(id, open.starting.position), RefusalEffect::NotApplied).await?
                .map_err(|reason| owner_feed_refusal(reason, "Changes pin refused"))?;
        }
        let reading = port.database().clone();
        let commands = commands.map(|command| command.map_err(|error| status_from_external(error, RefusalEffect::NotApplied)));
        let memory = verbs::change_feed_memory(admitted.memory());
        let mut replies = verbs::change_feed(bound, open, Arc::new(port), commands, memory);
        let service = self.clone();
        let replies: Replies<proto::ChangesReply> = Box::pin(async_stream::try_stream! {
            let _held = held;
            while let Some(reply) = next(&admitted, &mut replies, RefusalEffect::NotApplied).await? {
                let _charged = charge(admitted.memory(), reply.encoded_len(), 1)?;
                service.check_feed(&admitted, &reading)?;
                yield reply;
            }
        });
        Ok(Response::new(replies))
    }

    /// Relays a change feed to the writer's node: the open read ahead first, then each command as it arrives.
    async fn relay_changes(
        &self, admitted: Admitted, peer: rtdb_net::NetStream, metadata: MetadataMap, first: proto::ChangesCommand,
        mut commands: Streaming<proto::ChangesCommand>,
    ) -> Result<Response<Replies<proto::ChangesReply>>, Status> {
        let mut client = self.relay(peer).await?;
        let rest = async_stream::stream! {
            while let Ok(Some(command)) = commands.message().await {
                yield command;
            }
        };
        let forwarded = futures::stream::once(std::future::ready(first)).chain(rest);
        let replies = relayed_reply(run(&admitted, client.changes(relayed(&metadata, forwarded)), RefusalEffect::NotApplied).await)?;
        let replies: Replies<proto::ChangesReply> = Box::pin(replies.into_inner().map(move |reply| {
            let _admitted = &admitted;
            reply.map_err(|error| status_from_external(error, RefusalEffect::NotApplied))
        }));
        Ok(Response::new(replies))
    }

    /// Relays a read to its serving peer and installs that peer's delivery cutoff before forwarding pages.
    async fn relay_read(
        &self, admitted: Admitted, egress: &ConnectionEgress, peer: rtdb_net::NetStream, metadata: MetadataMap,
        body: proto::ReadRequest, index: Option<CertifiedCut>, report: ReadReport,
    ) -> Result<Response<Replies<proto::ReadReply>>, Status> {
        let mut client = self.relay(peer).await?;
        let mut request = relayed(&metadata, body);
        if let Some(CertifiedCut { basis, covering_seal }) = index {
            request.metadata_mut().insert_bin(READ_INDEX_HEADER, tonic::metadata::MetadataValue::from_bytes(&basis.to_bytes()));
            if let Some(seal) = covering_seal {
                request.metadata_mut().insert_bin(READ_INDEX_COVERING_HEADER, tonic::metadata::MetadataValue::from_bytes(&seal.encode_to_vec()));
            }
        }
        request.metadata_mut().insert(GATEWAY_ANSWER_DEADLINE_HEADER, tonic::metadata::MetadataValue::from_static("forward"));
        let replies = run(&admitted, client.read(request), RefusalEffect::NotApplied).await?
            .map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?;
        let wire_deadline = replies.metadata().get(GATEWAY_ANSWER_DEADLINE_HEADER).cloned();
        if let Some(value) = &wire_deadline {
            let cutoff = value.to_str().ok().and_then(|value| value.parse().ok())
                .and_then(|until| DeliveryCutoff::from_wire_nanos(until, Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall)))
                .ok_or_else(relay_read_deadline)?;
            egress.restrict(cutoff).map_err(|_| relay_read_deadline())?;
        }
        let mut replies = replies.into_inner();
        let fenced = wire_deadline.is_some();
        let routed = admitted.routed_delivery();
        let verifier = self.cut_verifier();
        let replies: Replies<proto::ReadReply> = Box::pin(async_stream::try_stream! {
            while let Some(reply) = next(&admitted, &mut replies, RefusalEffect::NotApplied).await? {
                match &reply.outcome {
                    Some(proto::read_reply::Outcome::Page(page)) => {
                        crate::protocol::status::observe_read_edep(&report, page, verifier)?;
                    }
                    Some(proto::read_reply::Outcome::Refusal(refusal)) => {
                        observe_wire_edep(&report, refusal.edep_evidence.as_ref(), None, verifier)?;
                        for owner in &refusal.registry_owners {
                            let version = edep::admit(owner.edep_evidence.as_ref(), Some(edep::Opening::CriticalPlaced), verifier)
                                .map_err(member_edep_status)?.map(|(_, version)| version);
                            report.observe_registry_cover(owner.owner, version).map_err(member_edep_status)?;
                        }
                    }
                    None => Err(internal_status("Missing read reply outcome", RefusalEffect::NotApplied))?,
                }
                if matches!(&reply.outcome, Some(proto::read_reply::Outcome::Page(_))) && !fenced {
                    Err(relay_read_deadline())?;
                }
                yield reply;
            }
        });
        let mut response = Response::new(replies);
        if routed && let Some(value) = wire_deadline {
            response.metadata_mut().insert(GATEWAY_ANSWER_DEADLINE_HEADER, value);
        }
        Ok(response)
    }

    async fn pin_feed(&self, request: Request<proto::PinFeedRequest>) -> Result<Response<proto::PinFeedReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let request = DecodedPinFeed::from(&body);
        let (call, _held) = match self.writer(&admitted, &request.name, None, Right::Write, WriterPurpose::Serving).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = self.relay(peer).await?;
                return relayed_reply(run(&admitted, client.pin_feed(relayed(&metadata, body)), RefusalEffect::MayHaveApplied).await);
            }
        };
        let bound = call.database_id();
        let held = verbs::pin_feed(bound, request, |request| call.pin_feed(request));
        let answered = run(&admitted, held, RefusalEffect::MayHaveApplied).await??;
        self.check(&admitted, call.database(), RefusalEffect::MayHaveApplied)?;
        Ok(Response::new(answered.reply))
    }

    async fn release_feed_pin(&self, request: Request<proto::ReleaseFeedPinRequest>) -> Result<Response<proto::ReleaseFeedPinReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let request = DecodedReleaseFeedPin::from(&body);
        let (call, _held) = match self.writer(&admitted, &request.name, None, Right::Write, WriterPurpose::Serving).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = self.relay(peer).await?;
                return relayed_reply(run(&admitted, client.release_feed_pin(relayed(&metadata, body)), RefusalEffect::MayHaveApplied).await);
            }
        };
        let bound = call.database_id();
        let released = verbs::release_feed_pin(bound, request, |pin_id| call.release_feed_pin(pin_id));
        let answered = run(&admitted, released, RefusalEffect::MayHaveApplied).await??;
        self.check(&admitted, call.database(), RefusalEffect::MayHaveApplied)?;
        Ok(Response::new(answered.reply))
    }

    async fn handoff(&self, request: Request<proto::HandoffRequest>) -> Result<Response<proto::HandoffReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let (call, _held) = match self.writer(&admitted, &body.database, None, Right::HandoffWriter, WriterPurpose::Serving).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = self.relay(peer).await?;
                return relayed_reply(run(&admitted, client.handoff(relayed(&metadata, body)), RefusalEffect::MayHaveApplied).await);
            }
        };
        let bound = call.database_id();
        let successor = match &self.0.routes {
            DataRoutes::Pool(pool) => pool.successor.as_deref(),
            DataRoutes::Catalog => None,
        };
        let request = DecodedHandoff::try_from(&body)?;
        let handed = verbs::handoff(bound, request, |predecessor| call.handoff(predecessor, successor));
        let answered = run(&admitted, handed, RefusalEffect::MayHaveApplied).await??;
        self.check(&admitted, call.database(), RefusalEffect::MayHaveApplied)?;
        Ok(Response::new(answered.reply))
    }

    async fn erase_status(&self, request: Request<proto::EraseStatusRequest>) -> Result<Response<proto::EraseStatusReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        // An erase status under the database's own authority wakes a parked database for erasure; one bound to a writer
        // epoch asks the serving writer.
        let purpose = if body.writer_epoch.is_none() { WriterPurpose::Erasure } else { WriterPurpose::Serving };
        let (call, _held) = match self.writer(&admitted, &body.database, body.writer_epoch, Right::Write, purpose).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = self.relay(peer).await?;
                return relayed_reply(run(&admitted, client.erase_status(relayed(&metadata, body)), RefusalEffect::MayHaveApplied).await);
            }
        };
        let bound = call.database_id();
        let request = DecodedEraseStatus::try_from(&body)?;
        let status = verbs::erase_status(bound, request, |request| call.erase_status(request));
        let reply = run(&admitted, status, RefusalEffect::MayHaveApplied).await??;
        self.check(&admitted, call.database(), RefusalEffect::MayHaveApplied)?;
        Ok(Response::new(reply))
    }

    /// Raises a database's history floor on its writer, as an erase status is served: under the database's own authority
    /// it wakes a parked database for erasure; one bound to a writer epoch asks the serving writer.
    async fn raise_floor(&self, request: Request<proto::RaiseFloorRequest>) -> Result<Response<proto::RaiseFloorReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let purpose = match body.writer_epoch { None => WriterPurpose::Erasure, Some(_) => WriterPurpose::Serving };
        let (call, _held) = match self.writer(&admitted, &body.database, body.writer_epoch, Right::Write, purpose).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = self.relay(peer).await?;
                return relayed_reply(run(&admitted, client.raise_floor(relayed(&metadata, body)), RefusalEffect::MayHaveApplied).await);
            }
        };
        let bound = call.database_id();
        let request = DecodedRaiseFloor::try_from(&body)?;
        let raised = verbs::raise_floor(bound, request, |requested| call.raise_floor(requested));
        let reply = run(&admitted, raised, RefusalEffect::MayHaveApplied).await??;
        self.check(&admitted, call.database(), RefusalEffect::MayHaveApplied)?;
        Ok(Response::new(reply))
    }

    async fn read_escrow_charge(&self, request: Request<proto::ReadEscrowChargeRequest>) -> Result<Response<proto::ReadEscrowChargeReply>, Status> {
        use rtdb_typed::escrow::{Action, ChargeRecovery, ChargeState, RecoveredCharge};
        use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};
        use proto::read_escrow_charge_reply::State;

        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let _charged = charge(admitted.memory(), body.encoded_len(), 2)?;
        let invalid = || invalid_request_status("Charge recovery requires an exact charge, fence-end cut and attempt horizon");
        let movement = rtdb_adapter_api::typed::escrow::escrow_movement_from_wire(body.charge.as_ref().ok_or_else(invalid)?)?;
        let Action::Release(charge) = movement.request.action else { return Err(invalid()); };
        let end = body.fence_end.as_ref().ok_or_else(invalid)?;
        let database = end.database_id.as_ref().try_into().map_err(|_| invalid())?;
        let recovery = ChargeRecovery {
            bound: movement.bound, account: movement.request.account, declaration_generation: movement.request.declaration_generation,
            charge, fence_end: TimedCut {
                basis: Cut::new(database, end.position), system_time: Timestamp(end.time_micros.ok_or_else(invalid)?),
            },
            possible_since: Timestamp(body.possible_since_micros.ok_or_else(invalid)?),
        };
        let (call, _held) = match self.writer(&admitted, &body.database, body.writer_epoch, Right::Write, WriterPurpose::Serving).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = self.relay(peer).await?;
                return relayed_reply(run(&admitted, client.read_escrow_charge(relayed(&metadata, body)), RefusalEffect::NotApplied).await);
            }
        };
        let refused = |reason| status_from_refusal(proto::Refusal::new(reason, RefusalEffect::NotApplied), "Escrow charge read refused");
        crate::protocol::database::admit(call.database_id(), &body.database_id).map_err(refused)?;
        let (cut, state) = run(&admitted, call.read_escrow_charge(recovery), RefusalEffect::NotApplied).await?.map_err(refused)?;
        self.check(&admitted, call.database(), RefusalEffect::NotApplied)?;
        let state = match state {
            RecoveredCharge::Absent => State::Absent(proto::Empty {}),
            RecoveredCharge::Present { units, state: ChargeState::Held } => State::Held(units),
            RecoveredCharge::Present { units, state: ChargeState::Released { at } } =>
                State::Released(proto::EscrowChargeTerminal { units, at_micros: at }),
            RecoveredCharge::Present { units, state: ChargeState::Abandoned { at } } =>
                State::Abandoned(proto::EscrowChargeTerminal { units, at_micros: at }),
        };
        Ok(Response::new(proto::ReadEscrowChargeReply {
            cut: Some(proto::Cut { database_id: to_wire(DatabaseId(cut.basis.database_id())), position: cut.basis.position(), time_micros: Some(cut.system_time.0) }),
            state: Some(state),
        }))
    }

    async fn recover_escrow_receipt(&self, request: Request<SubmitRequest>) -> Result<Response<proto::SubmitReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let bytes = body.encoded_len();
        let _charged = charge(admitted.memory(), bytes, 32)?;
        let decoded = DecodedSubmit::decode(&body, bytes)?;
        let (call, _held) = match self.writer(&admitted, &body.database, body.writer_epoch, Right::EscrowHold, WriterPurpose::Serving).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = self.relay(peer).await?;
                return relayed_reply(run(&admitted, client.recover_escrow_receipt(relayed(&metadata, body)), RefusalEffect::NotApplied).await);
            }
        };
        let reply = run(&admitted, call.recover_escrow_receipt(decoded), RefusalEffect::NotApplied).await??;
        self.check(&admitted, call.database(), RefusalEffect::NotApplied)?;
        Ok(Response::new(reply))
    }

    /// One submit session. Its first request binds the session's database and writer epoch; a later request naming
    /// others is refused `InvalidRequest`. Replies follow request order, and the session ends after a session-ending
    /// refusal.
    async fn submit(&self, request: Request<Streaming<SubmitRequest>>) -> Result<Response<Replies<proto::SubmitReply>>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let (metadata, _, mut requests) = request.into_parts();
        let Some(first) = run(&admitted, requests.message(), RefusalEffect::NotApplied).await?
            .map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?
        else {
            return Ok(Response::new(futures::stream::empty().boxed()));
        };
        let (name, writer_epoch) = (first.database.clone(), first.writer_epoch);
        let purpose = if first.basis_generation.is_some() { WriterPurpose::Speculative } else { WriterPurpose::Serving };
        let needed = match admitted.principal().capability() {
            Some(capability) if !capability.rights().contains(Right::Write)
                && capability.rights().contains(Right::EscrowHold) => Right::EscrowHold,
            _ => Right::Write,
        };
        self.admit(&admitted, &name, needed)?;
        let first_wire_bytes = first.encoded_len();
        let first_charge = charge(admitted.memory(), first_wire_bytes, 32)?;
        let mut first_decoded = None;
        let (database, held) = match self.ingress() {
            Some(ingress) => {
                let target = match ingress.writer(&name, admitted.principal(), admitted.origin(), purpose).await {
                    Err(error) if purpose == WriterPurpose::Speculative && error.is(&rtdb_value::error::Kind::Route(rtdb_value::error::RouteRefusal::NotSeat)) => {
                        return Err(status_from_refusal(
                            proto::Refusal::new(Reason::GenerationEnded(proto::Empty {}), RefusalEffect::NotApplied),
                            "The speculative basis generation ended",
                        ));
                    }
                    // A parked suspended database refuses a Serving wake. A submit session under the database's own
                    // authority whose first submit asks only erasure wakes it for erasure instead: a suspension never
                    // blocks the right to erasure. Its writer admits each submit by its own kind, so a later write is
                    // still refused; a first submit that asks more keeps the refusal, and nothing wakes for a write.
                    Err(error) if purpose == WriterPurpose::Serving && error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Suspended)) && writer_epoch.is_none() => {
                        let decoded = first_decoded.insert(DecodedSubmit::decode(&first, first_wire_bytes));
                        if decoded.as_ref().is_ok_and(DecodedSubmit::erases_only) {
                            ingress.writer(&name, admitted.principal(), admitted.origin(), WriterPurpose::Erasure).await
                        } else {
                            Err(error)
                        }
                    }
                    target => target,
                };
                match target.map_err(pre)? {
                    WriterTarget::Local { catalog, hold } => self.attachment(&admitted, &catalog, Some(hold))?,
                    WriterTarget::Peer(peer) => return self.relay_submit(admitted, peer, metadata, first, requests).await,
                }
            }
            None => self.attachment(&admitted, &name, None)?,
        };
        let mut call = self.unbound(&admitted, writer_epoch).bind(database, needed).map_err(pre)?;
        let first_digest = rtdb_adapter_api::evidence::member_read::message_digest(&first);
        let first = first_decoded.unwrap_or_else(|| DecodedSubmit::decode(&first, first_wire_bytes));
        let binding = match &first {
            Ok(frame) => run(&admitted, async {
                let binding = call.bind_writer(frame.basis).await?;
                match call.writer_epoch {
                    Some(epoch) if frame.basis.is_none() && epoch != binding.epoch.0 => {
                        Err(Reason::Fenced(proto::refusal::Fenced { fence: None, current: None, raised_at: None, epoch: Some(binding.epoch.0) }))
                    }
                    _ => Ok(binding),
                }
            }, RefusalEffect::NotApplied).await?,
            Err(_) => Err(Reason::InvalidRequest(proto::Empty {})),
        };
        let database = Arc::clone(call.database());
        let mut session = verbs::SubmitSession::new(binding, self.cut_verifier());
        let service = self.clone();
        let replies: Replies<proto::SubmitReply> = Box::pin(async_stream::try_stream! {
            let _held = held;
            // The submit read ahead to bind the session goes first.
            let mut pending = Some((first, first_charge, first_digest));
            loop {
                let (request, _charged, digest) = match pending.take() {
                    Some(request) => request,
                    None => {
                        let Some(request) = run(&admitted, requests.message(), RefusalEffect::NotApplied).await?
                            .map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?
                        else { break };
                        if request.database != name || request.writer_epoch != writer_epoch {
                            Err(invalid_request_status("A submit session names one database and writer epoch"))?;
                        }
                        let wire_bytes = request.encoded_len();
                        let charged = charge(admitted.memory(), wire_bytes, 32)?;
                        let digest = rtdb_adapter_api::evidence::member_read::message_digest(&request);
                        (DecodedSubmit::decode(&request, wire_bytes), charged, digest)
                    }
                };
                let request = request?;
                call.descendant_reader = service.descendant_reader(&admitted, &metadata, digest);
                let database_id = to_wire(request.database);
                let (decided, mut progress) = tokio::sync::oneshot::channel();
                let submitted = session.submit(request, |writer, order| call.submit(writer, order, decided));
                let submitted = run(&admitted, submitted, RefusalEffect::MayHaveApplied);
                tokio::pin!(submitted);
                let progress_reply = |decided: rtdb_typed::submit::Decided| proto::SubmitReply {
                    database_id: database_id.clone(), refusal_site: None,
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
                    service.check(&admitted, &database, RefusalEffect::MayHaveApplied)?;
                    yield progress_reply(decided);
                }
                let submitted = match result {
                    Some(result) => result,
                    None => submitted.await,
                }??;
                service.check(&admitted, &database, RefusalEffect::MayHaveApplied)?;
                yield submitted.reply;
                if submitted.end_session {
                    break;
                }
            }
        });
        Ok(Response::new(replies))
    }

    /// Relays a submit session to the writer's node: the submit read ahead first, then the rest as they arrive.
    async fn relay_submit(
        &self, admitted: Admitted, peer: rtdb_net::NetStream, metadata: MetadataMap, first: SubmitRequest,
        mut requests: Streaming<SubmitRequest>,
    ) -> Result<Response<Replies<proto::SubmitReply>>, Status> {
        let mut client = self.relay(peer).await?;
        let (input_failure, mut failed_input) = tokio::sync::oneshot::channel();
        let forwarded = async_stream::stream! {
            yield first;
            loop {
                match requests.message().await {
                    Ok(Some(request)) => yield request,
                    Ok(None) => break,
                    Err(error) => {
                        let _ = input_failure.send(status_from_external(error, RefusalEffect::NotApplied));
                        break;
                    }
                }
            }
        };
        let replies = relayed_reply(run(&admitted, client.submit(relayed(&metadata, forwarded)), RefusalEffect::MayHaveApplied).await)?;
        let mut peer_replies = replies.into_inner();
        let replies: Replies<proto::SubmitReply> = Box::pin(async_stream::try_stream! {
            let _admitted = admitted;
            while let Some(reply) = peer_replies.next().await {
                yield reply.map_err(|error| status_from_external(error, RefusalEffect::MayHaveApplied))?;
            }
            if let Ok(error) = failed_input.try_recv() {
                Err(error)?;
            }
        });
        Ok(Response::new(replies))
    }

    async fn sealed_changes(&self, request: Request<proto::SealedChangesRequest>) -> Result<Response<proto::SealedChangesReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        read_right(&admitted)?;
        let origin = admitted.origin();
        let body = request.into_inner();
        if let Some(authorized_pool) = origin.authorized_pool.as_ref() {
            require_owner_scope(true, body.owner_scope.is_some())?;
            let DataRoutes::Pool(routes) = &self.0.routes else {
                return Err(forbidden_status("An owner-scoped archive requires a data pool"));
            };
            let mut decoded = DecodedSealedChanges::try_from(body)?;
            let scope = decoded.owner_scope.take().expect("the routed request names an owner scope");
            let range = decoded.range;
            let response = run(&admitted, OwnerFeedPort::sealed(Arc::clone(&routes.heads), decoded, scope,
                authorized_pool.as_str(), Arc::clone(admitted.principal()), origin.clone()), RefusalEffect::NotApplied).await?;
            return Ok(Response::new(verbs::sealed_changes_reply(range, response)?));
        }
        let backend = self.heads(&admitted, body.writer_epoch)?;
        Ok(Response::new(run(&admitted, verbs::sealed_changes(&backend, body), RefusalEffect::NotApplied).await??))
    }

    async fn sealed_read(&self, request: Request<proto::SealedReadRequest>) -> Result<Response<proto::SealedReadReply>, Status> {
        let report = ReadReport::from(request.get_ref().report_work);
        self.sealed_read_with_report(request, &report).await.map_err(|error| read_status(error, &report, self.cut_verifier()))
    }

    async fn sealed_read_with_report(
        &self, request: Request<proto::SealedReadRequest>, report: &ReadReport,
    ) -> Result<Response<proto::SealedReadReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        read_right(&admitted)?;
        let body = request.into_inner();
        let resume_bytes = body.resume_bytes();
        let _cursor_charge = (resume_bytes > 0).then(|| charge(admitted.memory(), resume_bytes, 4)).transpose()?;
        let backend = self.heads(&admitted, None)?;
        Ok(Response::new(run(&admitted, verbs::sealed_read(&backend, body, report), RefusalEffect::NotApplied).await??))
    }

    async fn pending_row_dues(&self, request: Request<proto::PendingRowDuesRequest>) -> Result<Response<proto::PendingRowDuesReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        read_right(&admitted)?;
        let body = request.into_inner();
        let backend = self.heads(&admitted, body.writer_epoch)?;
        Ok(Response::new(run(&admitted, verbs::pending_row_dues(&backend, body), RefusalEffect::NotApplied).await??))
    }

    // The shared heads route admits ReadFootprint against each exact target before opening its operational projection.
    async fn retained_footprint(&self, request: Request<proto::RetainedFootprintRequest>) -> Result<Response<proto::RetainedFootprintReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let body = request.into_inner();
        let backend = self.heads(&admitted, None)?;
        Ok(Response::new(run(&admitted, verbs::retained_footprint(&backend, body), RefusalEffect::NotApplied).await??))
    }

    async fn retained_floor(&self, request: Request<proto::RetainedFloorRequest>) -> Result<Response<proto::RetainedFloorReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let body = request.into_inner();
        let backend = self.heads(&admitted, None)?;
        Ok(Response::new(run(&admitted, verbs::retained_floor(&backend, body), RefusalEffect::NotApplied).await??))
    }

    async fn restorable_floors(&self, request: Request<proto::RestorableFloorsRequest>) -> Result<Response<proto::RestorableFloorsReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let body = request.into_inner();
        let backend = self.heads(&admitted, None)?;
        Ok(Response::new(run(&admitted, verbs::restorable_floors(&backend, body), RefusalEffect::NotApplied).await??))
    }

    async fn logical_census(&self, request: Request<proto::LogicalCensusRequest>) -> Result<Response<proto::LogicalCensusReply>, Status> {
        self.require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let body = request.into_inner();
        let backend = self.heads(&admitted, None)?;
        Ok(Response::new(run(&admitted, verbs::logical_census(&backend, body), RefusalEffect::NotApplied).await??))
    }

    async fn family_relay_capabilities(&self, request: Request<proto::Empty>) -> Result<Response<proto::Capabilities>, Status> {
        rtdb_grpc::admission::PublicCall::of(&request)?;
        self.require_features(request.metadata())?;
        let family_subjects = self.family_member_routing().is_some();
        Ok(Response::new(advertised_capabilities(false, family_subjects, false)))
    }

    async fn capabilities(&self, request: Request<proto::Empty>) -> Result<Response<proto::Capabilities>, Status> {
        self.require_features(request.metadata())?;
        Admitted::of(&request)?;
        Ok(Response::new(advertised_capabilities(self.supports_owner_feeds(), self.family_member_routing().is_some(), self.supports_owner_counters())))
    }
}

fn place_right(table: &rtdb_typed::model::TableName, key: &[u8], visibility: &DecisionVisibility) -> Right {
    if *table == rtdb_typed::erase::binding::table()
        && let Some((place, subject)) = rtdb_value::place::split_key(key)
        && (1..=rtdb_typed::model::MAX_KEY_BYTES).contains(&place.len())
        && subject.len() == 32
        && visibility.admits_write_label(place)
    {
        Right::Write
    } else {
        Right::Read
    }
}

fn place_reply(cell: Cell, owner_hint: u32) -> proto::PlaceReply {
    let unit_prefix = verbs::advertises_home_unit_prefix().then(|| Cell::unit_prefix(cell));
    let cell = match cell {
        Cell::Home => None,
        Cell::At(cell) => Some(cell),
    };
    proto::PlaceReply { cell, owner_hint, unit_prefix }
}

/// The answer to a path this service does not serve.
fn unimplemented() -> http::Response<Body> {
    crate::protocol::status::unsupported_status("rtdb.data.v1.Data", "Unknown rtdb.data.v1.Data method").into_http()
}

macro_rules! unary {
    ($service:expr, $request:expr, $handler:ident, $req:ty, $reply:ty) => {
        unary!($service, $request, $handler, $req, $reply, ProstCodec::default())
    };
    ($service:expr, $request:expr, $handler:ident, $req:ty, $reply:ty, $codec:expr) => {{
        struct Method(DataService);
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

/// Decode and encode a Read forwarded by a cell ingress using the ordinary Read budgets.
pub async fn serve_forwarded_read<F, Fut, S>(request: http::Request<Body>, forward: F) -> http::Response<Body>
where
    F: FnOnce(Request<proto::ReadRequest>) -> Fut,
    Fut: Future<Output = Result<Response<S>, Status>>,
    S: Stream<Item = Result<proto::ReadReply, Status>> + Send + 'static,
{
    struct Method<F>(Option<F>);
    impl<F, Fut, S> ServerStreamingService<proto::ReadRequest> for Method<F>
    where
        F: FnOnce(Request<proto::ReadRequest>) -> Fut,
        Fut: Future<Output = Result<Response<S>, Status>>,
        S: Stream<Item = Result<proto::ReadReply, Status>> + Send + 'static,
    {
        type Response = proto::ReadReply;
        type ResponseStream = S;
        type Future = Fut;

        fn call(&mut self, request: Request<proto::ReadRequest>) -> Fut {
            self.0.take().expect("a Read has one request")(request)
        }
    }
    Grpc::new(ReadCodec::default())
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
        .server_streaming(Method(Some(forward)), request).await
}

/// Decode a routed member exchange at cell ingress before sending it to the target pool.
pub async fn serve_forwarded_member<M, R, F, Fut>(request: http::Request<Body>, forward: F) -> http::Response<Body>
where
    M: Message + Default + Send + 'static,
    R: Message + Send + 'static,
    F: FnOnce(Request<M>) -> Fut,
    Fut: Future<Output = Result<Response<R>, Status>>,
{
    struct Method<F>(Option<F>);
    impl<M, R, F, Fut> UnaryService<M> for Method<F>
    where
        F: FnOnce(Request<M>) -> Fut,
        Fut: Future<Output = Result<Response<R>, Status>>,
    {
        type Response = R;
        type Future = Fut;

        fn call(&mut self, request: Request<M>) -> Fut {
            self.0.take().expect("a member exchange has one request")(request)
        }
    }
    Grpc::new(ProstCodec::default())
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
        .unary(Method(Some(forward)), request).await
}

impl Service<http::Request<Body>> for DataService {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        if let Err(status) = rtdb_grpc::router::require_egress::<Arc<ConnectionEgress>>(request.extensions()) {
            return Box::pin(async move { Ok(Self::refusal(status).into_http()) });
        }
        let service = self.clone();
        match request.uri().path() {
            data_paths::READ => {
                struct Method(DataService);
                impl ServerStreamingService<proto::ReadRequest> for Method {
                    type Response = proto::ReadReply;
                    type ResponseStream = Replies<proto::ReadReply>;
                    type Future = BoxFuture<Result<Response<Self::ResponseStream>, Status>>;
                    fn call(&mut self, request: Request<proto::ReadRequest>) -> Self::Future {
                        let service = self.0.clone();
                        Box::pin(async move { service.read(request).await })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ReadCodec::default())
                        .max_decoding_message_size(MAX_MESSAGE_BYTES)
                        .max_encoding_message_size(MAX_MESSAGE_BYTES);
                    Ok(grpc.server_streaming(Method(service), request).await)
                })
            }
            data_paths::SUBMIT => {
                struct Method(DataService);
                impl StreamingService<SubmitRequest> for Method {
                    type Response = proto::SubmitReply;
                    type ResponseStream = Replies<proto::SubmitReply>;
                    type Future = BoxFuture<Result<Response<Self::ResponseStream>, Status>>;
                    fn call(&mut self, request: Request<Streaming<SubmitRequest>>) -> Self::Future {
                        let service = self.0.clone();
                        Box::pin(async move { service.submit(request).await })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(CheckedRequestCodec::default())
                        .max_decoding_message_size(MAX_MESSAGE_BYTES)
                        .max_encoding_message_size(MAX_MESSAGE_BYTES);
                    Ok(grpc.streaming(Method(service), request).await)
                })
            }
            data_paths::CHANGES => {
                struct Method(DataService);
                impl StreamingService<proto::ChangesCommand> for Method {
                    type Response = proto::ChangesReply;
                    type ResponseStream = Replies<proto::ChangesReply>;
                    type Future = BoxFuture<Result<Response<Self::ResponseStream>, Status>>;
                    fn call(&mut self, request: Request<Streaming<proto::ChangesCommand>>) -> Self::Future {
                        let service = self.0.clone();
                        Box::pin(async move { service.changes(request).await })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(CheckedRequestCodec::default())
                        .max_decoding_message_size(MAX_MESSAGE_BYTES)
                        .max_encoding_message_size(MAX_MESSAGE_BYTES);
                    Ok(grpc.streaming(Method(service), request).await)
                })
            }
            data_paths::SEALED_CHANGES => {
                unary!(service, request, sealed_changes, proto::SealedChangesRequest, proto::SealedChangesReply, ReadCodec::default())
            }
            data_paths::ADMIT_PUBLICATION_PART => {
                unary!(service, request, admit_publication_part, proto::AdmitPublicationPartRequest,
                    proto::AdmitPublicationPartReply, CheckedRequestCodec::default())
            }
            data_paths::PUBLISH => {
                unary!(service, request, publish, proto::PublishRequest, proto::SubmitReply, CheckedRequestCodec::default())
            }
            data_paths::PUBLISH_PAGES => {
                struct Method(DataService);
                impl ServerStreamingService<proto::PublishRequest> for Method {
                    type Response = proto::PublicationReplyPage;
                    type ResponseStream = Replies<proto::PublicationReplyPage>;
                    type Future = BoxFuture<Result<Response<Self::ResponseStream>, Status>>;
                    fn call(&mut self, request: Request<proto::PublishRequest>) -> Self::Future {
                        let service = self.0.clone();
                        Box::pin(async move { service.publish_pages(request).await })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(CheckedRequestCodec::default())
                        .max_decoding_message_size(MAX_MESSAGE_BYTES)
                        .max_encoding_message_size(MAX_MESSAGE_BYTES);
                    Ok(grpc.server_streaming(Method(service), request).await)
                })
            }
            data_paths::ABANDON => unary!(service, request, abandon, proto::AbandonRequest, proto::AbandonReply),
            data_paths::READ_INDEX => unary!(service, request, read_index, proto::ReadIndexRequest, proto::ReadIndexReply),
            data_paths::READ_ESCROW_CHARGE => unary!(service, request, read_escrow_charge, proto::ReadEscrowChargeRequest, proto::ReadEscrowChargeReply, CheckedRequestCodec::default()),
            data_paths::RECOVER_ESCROW_RECEIPT => unary!(service, request, recover_escrow_receipt, SubmitRequest, proto::SubmitReply, CheckedRequestCodec::default()),
            data_paths::FAMILY_RELAY_CAPABILITIES => unary!(service, request, family_relay_capabilities, proto::Empty, proto::Capabilities),
            data_paths::FAMILY_SCAN => {
                struct Method(DataService);
                impl StreamingService<proto::FamilyScanCommand> for Method {
                    type Response = proto::FamilyScanStep;
                    type ResponseStream = Replies<proto::FamilyScanStep>;
                    type Future = BoxFuture<Result<Response<Self::ResponseStream>, Status>>;
                    fn call(&mut self, request: Request<Streaming<proto::FamilyScanCommand>>) -> Self::Future {
                        let service = self.0.clone();
                        Box::pin(async move { service.family_scan(request).await })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(CheckedRequestCodec::default())
                        .max_decoding_message_size(MAX_MESSAGE_BYTES)
                        .max_encoding_message_size(MAX_MESSAGE_BYTES);
                    Ok(grpc.streaming(Method(service), request).await)
                })
            }
            data_paths::FAMILY_MEMBER_PAGE => unary!(service, request, family_member_page, proto::FamilyMemberPageRequest, proto::FamilyMemberPageReply),
            data_paths::DESCENDANT_BINDING_PROBE => unary!(service, request, descendant_binding_probe, proto::DescendantBindingProbeRequest, proto::DescendantBindingProbeReply),
            data_paths::PLACE => unary!(service, request, place, proto::PlaceRequest, proto::PlaceReply),
            data_paths::READ_FENCES => unary!(service, request, read_fences, proto::ReadFencesRequest, proto::FencePage),
            data_paths::WATCH_INDEX_COVERAGE => unary!(service, request, watch_index_coverage, proto::WatchIndexCoverageRequest, proto::WatchIndexCoverageReply),
            data_paths::SUBSCRIBE_GLOBAL_CHANGES => {
                struct Method(DataService);
                impl ServerStreamingService<proto::SubscribeGlobalChangesRequest> for Method {
                    type Response = proto::GlobalChangesPage;
                    type ResponseStream = Replies<proto::GlobalChangesPage>;
                    type Future = BoxFuture<Result<Response<Self::ResponseStream>, Status>>;
                    fn call(&mut self, request: Request<proto::SubscribeGlobalChangesRequest>) -> Self::Future {
                        let service = self.0.clone();
                        Box::pin(async move { service.subscribe_global_changes(request).await })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default())
                        .max_decoding_message_size(MAX_MESSAGE_BYTES)
                        .max_encoding_message_size(MAX_MESSAGE_BYTES);
                    Ok(grpc.server_streaming(Method(service), request).await)
                })
            }
            data_paths::OWNER_COUNTER_PAGE => unary!(service, request, owner_counter_page, proto::OwnerCounterPageRequest, proto::OwnerCounterPage),
            data_paths::READ_GLOBAL_GENERATIONS => unary!(service, request, read_global_generations, proto::ReadGlobalGenerationsRequest, proto::ReadGlobalGenerationsReply),
            data_paths::LIST_FENCE_ENROLLMENTS => unary!(service, request, list_fence_enrollments, proto::ListFenceEnrollmentsRequest, proto::ListFenceEnrollmentsReply),
            data_paths::SWAP_FENCE_LINEAGE => unary!(service, request, swap_fence_lineage, proto::SwapFenceLineageRequest, proto::SwapFenceLineageReply),
            data_paths::PLACE_CENSUS => unary!(service, request, place_census, proto::PlaceCensusRequest, proto::PlaceCensusReply),
            data_paths::SEALED_READ => {
                unary!(service, request, sealed_read, proto::SealedReadRequest, proto::SealedReadReply, ReadCodec::default())
            }
            data_paths::LOOKUP_REACTION_LANE => unary!(service, request, lookup_reaction_lane, proto::LookupReactionLaneRequest, proto::LookupReactionLaneReply),
            data_paths::PENDING_ROW_DUES => {
                unary!(service, request, pending_row_dues, proto::PendingRowDuesRequest, proto::PendingRowDuesReply)
            }
            data_paths::PIN_FEED => unary!(service, request, pin_feed, proto::PinFeedRequest, proto::PinFeedReply),
            data_paths::RELEASE_FEED_PIN => unary!(service, request, release_feed_pin, proto::ReleaseFeedPinRequest, proto::ReleaseFeedPinReply),
            data_paths::HANDOFF => unary!(service, request, handoff, proto::HandoffRequest, proto::HandoffReply),
            data_paths::ERASE_STATUS => {
                unary!(service, request, erase_status, proto::EraseStatusRequest, proto::EraseStatusReply)
            }
            data_paths::RAISE_FLOOR => {
                unary!(service, request, raise_floor, proto::RaiseFloorRequest, proto::RaiseFloorReply)
            }
            data_paths::RETAINED_FOOTPRINT => {
                unary!(service, request, retained_footprint, proto::RetainedFootprintRequest, proto::RetainedFootprintReply)
            }
            data_paths::RESTORABLE_FLOORS => {
                unary!(service, request, restorable_floors, proto::RestorableFloorsRequest, proto::RestorableFloorsReply)
            }
            data_paths::RETAINED_FLOOR => {
                unary!(service, request, retained_floor, proto::RetainedFloorRequest, proto::RetainedFloorReply)
            }
            data_paths::LOGICAL_CENSUS => {
                unary!(service, request, logical_census, proto::LogicalCensusRequest, proto::LogicalCensusReply)
            }
            data_paths::CAPABILITIES => unary!(service, request, capabilities, proto::Empty, proto::Capabilities),
            _ => Box::pin(async move { Ok(unimplemented()) }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn report_work_changes_neither_the_charged_request_nor_peer_cut_admission() {
        let mut plain = proto::ReadRequest { database: "orders".into(), ..Default::default() };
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
        metadata.append(REQUIRE_FEATURES, "typed.describe, typed.stage-lease, typed.speculative-read".parse().unwrap());
        metadata.append(REQUIRE_FEATURES, OWNER_RELAY_FEATURE.parse().unwrap());
        require_features(&metadata, true, false, false).unwrap();
        metadata.append(REQUIRE_FEATURES, "typed.total-frame, typed.future".parse().unwrap());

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

    #[test]
    fn only_a_peer_can_supply_a_single_certified_head_cut() {
        let basis = Cut::new([2; 16], 42);
        let value = tonic::metadata::MetadataValue::from_bytes(&basis.to_bytes());
        let mut metadata = MetadataMap::new();
        let request = proto::ReadRequest::default();
        assert_eq!(peer_read_index(false, &metadata, &DecodedRead::try_from(&request).unwrap()).unwrap(), None);
        metadata.insert_bin(READ_INDEX_HEADER, value.clone());
        assert!(peer_read_index(false, &metadata, &DecodedRead::try_from(&request).unwrap()).is_err());
        assert_eq!(peer_read_index(true, &metadata, &DecodedRead::try_from(&request).unwrap()).unwrap(), Some(CertifiedCut { basis, covering_seal: None }));
        let pinned = proto::ReadRequest {
            database_id: Some(to_wire(DatabaseId([2; 16]))),
            selector: ReadAt::Exact(43).to_wire(),
            ..Default::default()
        };
        assert!(peer_read_index(true, &metadata, &DecodedRead::try_from(&pinned).unwrap()).is_err());
        let speculative = proto::ReadRequest {
            database_id: Some(to_wire(DatabaseId([2; 16]))),
            selector: ReadAt::Speculative.to_wire(),
            ..Default::default()
        };
        assert!(peer_read_index(true, &metadata, &DecodedRead::try_from(&speculative).unwrap()).is_err());
        let mut writer_only = DecodedRead::try_from(&request).unwrap();
        writer_only.describes = true;
        assert!(peer_read_index(true, &metadata, &writer_only).is_err());
        let covering = proto::SealEvidence::default();
        metadata.insert_bin(READ_INDEX_COVERING_HEADER, tonic::metadata::MetadataValue::from_bytes(&covering.encode_to_vec()));
        assert!(peer_read_index(true, &metadata, &DecodedRead::try_from(&request).unwrap()).is_err());
        let request = proto::ReadRequest { require_cut_evidence: true, ..request };
        assert_eq!(peer_read_index(true, &metadata, &DecodedRead::try_from(&request).unwrap()).unwrap(), Some(CertifiedCut { basis, covering_seal: Some(covering) }));
        metadata.append_bin(READ_INDEX_HEADER, value);
        assert!(peer_read_index(true, &metadata, &DecodedRead::try_from(&request).unwrap()).is_err());
    }

    #[test]
    fn read_and_writer_calls_can_be_relayed_and_directory_calls_are_ordinary() {
        for path in [
            data_paths::SUBMIT, data_paths::ADMIT_PUBLICATION_PART, data_paths::PUBLISH, data_paths::PUBLISH_PAGES, data_paths::ABANDON,
            data_paths::ERASE_STATUS, data_paths::PIN_FEED, data_paths::RELEASE_FEED_PIN,
            data_paths::HANDOFF, data_paths::RAISE_FLOOR, data_paths::READ_INDEX, data_paths::RECOVER_ESCROW_RECEIPT, data_paths::READ_ESCROW_CHARGE,
        ] {
            assert_eq!(DataService::route(path), Some(Route::Writer), "{path}");
        }
        for path in [
            data_paths::SEALED_READ, data_paths::PENDING_ROW_DUES,
            data_paths::RETAINED_FOOTPRINT, data_paths::RESTORABLE_FLOORS, data_paths::RETAINED_FLOOR, data_paths::LOGICAL_CENSUS,
            data_paths::CAPABILITIES,
        ] {
            assert_eq!(DataService::route(path), Some(Route::Ordinary), "{path}");
        }
        assert_eq!(DataService::route(data_paths::CHANGES), Some(Route::OwnerChanges));
        assert_eq!(DataService::route(data_paths::SEALED_CHANGES), Some(Route::OwnerSealedChanges));
        assert_eq!(DataService::route(data_paths::READ), Some(Route::Read));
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
    fn an_unknown_data_method_is_unimplemented_with_a_typed_refusal() {
        let response = unimplemented();
        let code = response.headers().get("grpc-status").expect("grpc-status");
        assert_eq!(code, (tonic::Code::Unimplemented as i32).to_string().as_str());
        assert!(response.headers().contains_key("grpc-status-details-bin"), "the refusal rides in the status details");
    }

    #[test]
    fn a_binding_minter_opens_its_exact_address_under_its_write_label() {
        use rtdb_value::{labels::{ReaderScope, WriteLabels}, place::row_key};

        let binding = rtdb_typed::erase::binding::table();
        let other = rtdb_typed::model::TableName::new("app", "rows").unwrap();
        let write_scope = ReaderScope::PublicOnly.for_decision()
            .with_write_labels(WriteLabels::Only([b"singleton".to_vec()].into()));
        let read_scope = ReaderScope::Unrestricted.for_decision()
            .with_write_labels(WriteLabels::Only(Default::default()));
        let key = row_key(b"singleton", &[7; 32]);
        assert_eq!(place_right(&binding, &key, &write_scope), Right::Write);
        assert_eq!(place_right(&binding, &key, &read_scope), Right::Read);
        assert_eq!(place_right(&other, &key, &write_scope), Right::Read);
        assert_eq!(place_right(&binding, &row_key(b"other", &[7; 32]), &write_scope), Right::Read);
        assert_eq!(place_right(&binding, &row_key(b"singleton", &[7; 31]), &write_scope), Right::Read);
    }

    #[test]
    fn place_reply_unit_prefix_is_the_cell_or_the_home_prefix() {
        use rtdb_value::unit_digest::HOME_UNIT_PREFIX;

        for (cell, owner, expected_cell, expected_prefix) in [
            (Cell::Home, 0, None, HOME_UNIT_PREFIX),
            (Cell::At(0), 1, Some(0), 0),
            (Cell::At(7), 2, Some(7), 7),
            (Cell::At(u64::MAX), 3, Some(u64::MAX), u64::MAX),
        ] {
            let reply = place_reply(cell, owner);
            let decoded = proto::PlaceReply::decode(reply.encode_to_vec().as_slice()).unwrap();
            assert_eq!((decoded.cell, decoded.owner_hint, decoded.unit_prefix), (expected_cell, owner, Some(expected_prefix)));
        }
    }

    #[test]
    fn owner_relay_is_negotiated_only_where_both_feed_handlers_are_available() {
        let mut metadata = MetadataMap::new();
        metadata.append(REQUIRE_FEATURES, OWNER_RELAY_FEATURE.parse().unwrap());
        for (path, route) in [
            (data_paths::CHANGES, Route::OwnerChanges),
            (data_paths::SEALED_CHANGES, Route::OwnerSealedChanges),
        ] {
            assert!(rtdb_wire::grpc::pool::owner_feed_path(path));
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
        metadata.append(REQUIRE_FEATURES, FAMILY_RELAY_FEATURE.parse().unwrap());
        assert_eq!(data_paths::FAMILY_SCAN, rtdb_wire::grpc::pool::FAMILY_SCAN_PATH);
        assert_eq!(data_paths::FAMILY_RELAY_CAPABILITIES, rtdb_wire::grpc::pool::FAMILY_RELAY_CAPABILITIES_PATH);
        for path in [data_paths::FAMILY_MEMBER_PAGE, data_paths::DESCENDANT_BINDING_PROBE] {
            assert_eq!(DataService::route(path), Some(Route::FamilyMember));
            assert_eq!(rtdb_wire::grpc::pool::authorized_pool_feature(path), Some(FAMILY_RELAY_FEATURE));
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
        use rtdb_value::unit_digest::HOME_UNIT_PREFIX;

        let reply = verbs::capabilities();
        let decoded = proto::Capabilities::decode(reply.encode_to_vec().as_slice()).unwrap();
        assert!(decoded.features.iter().any(|name| name == "units.home-prefix"));
        assert_eq!(decoded.home_unit_prefix, Some(HOME_UNIT_PREFIX));
    }

    #[test]
    fn capabilities_publish_delete_before_images() {
        let reply = verbs::capabilities();
        let decoded = proto::Capabilities::decode(reply.encode_to_vec().as_slice()).unwrap();
        assert!(decoded.features.iter().any(|name| name == "typed.delete-before-image"));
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
            retry_key: bytes::Bytes::from_static(&[5; 16]),
            mutations: vec![proto::Mutation {
                bound_debits: Vec::new(),
                op: Some(proto::mutation::Op::Erase(proto::EraseUnits {
                    generation_units: vec![], units: vec![bytes::Bytes::from_static(b"subject-unit")],
                    permit_digest: bytes::Bytes::from_static(&[7; 32]),
                    hold: None,
                })),
            }],
            ..Default::default()
        }
    }

    fn erases_only(request: &SubmitRequest) -> bool {
        DecodedSubmit::decode(request, request.encoded_len()).is_ok_and(|decoded| decoded.erases_only())
    }

    /// Pool ingress retries a submit session refused `rtdb/suspended` with an erasure wake only when its first submit
    /// asks only erasure; a write or a mixed submit keeps the refusal.
    #[test]
    fn a_suspended_submit_session_wakes_for_erasure_only_on_an_erase_only_first_submit() {
        assert!(erases_only(&erase()));
        let mut mixed = erase();
        mixed.mutations.push(proto::Mutation { bound_debits: Vec::new(), op: Some(proto::mutation::Op::Delete(proto::RowId {
            table: Some(proto::Table { schema: "app".into(), name: "notes".into() }),
            id: bytes::Bytes::from_static(b"a"), place: bytes::Bytes::from_static(b"tenant"),
        })) });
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
        let delete = proto::Mutation { bound_debits: Vec::new(), op: Some(proto::mutation::Op::Delete(proto::RowId {
            table: Some(table), id: bytes::Bytes::from_static(b"a"), place: bytes::Bytes::from_static(b"tenant"),
        })) };
        assert!(!erases_only(&alternative(vec![delete])), "an alternative that writes never wakes it");
        assert!(!erases_only(&alternative(Vec::new())), "a submit with no mutation erases nothing");
    }
}

fn member_edep_status(error: rtdb_value::error::Anomaly) -> Status {
    crate::protocol::status::status_from_anomaly(error, RefusalEffect::NotApplied)
}
