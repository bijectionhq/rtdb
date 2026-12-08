//! The passive tonic gRPC service `rtdb.data.v1.Data` (Pass N §3.3): typed-table reads, submits, the typed change
//! feed, holds, writer handoff, erase status, and the data directory reads, served on the pool's one HTTP/2 listener
//! behind the shared admission ([`rtdb_session::admission::grpc`]).
//!
//! Each RPC decodes its typed request, resolves the database its `database` field names (on this node's catalog, or
//! through pool ingress, which may relay a writer call to the writer's node over [`rtdb_adapter_api::DataClient`]),
//! binds the call to that database under the admitted principal and the request's `writer_epoch`, and answers through
//! the transport-free verbs ([`rtdb_cell_api::protocol::verbs`]). Every reply is re-checked against the call's
//! attachment before it leaves, and every read page is handed to the connection's answer egress under its custody
//! delivery grant.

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
use rtdb_cell::database_handle::delivery::{DeliveryCutoff, DeliveryGrant, egress::routed_answer_cutoff};
use rtdb_cell_api::AdapterHeadsRoute;
use rtdb_cell_api::protocol::{
    HeadsBackend, ReadStream, RefusalEffect, lower_submit_branches,
    proto::{self, SubmitRequest, refusal::Reason},
    status::{
        cancelled_status, forbidden_status, internal_status, invalid_request_status, status_from_anomaly,
        status_from_external, unavailable_status, unsupported_status,
    },
    verbs,
};
use rtdb_session::admission::grpc::{Admitted, AdmittedRoutes, Route};
use rtdb_session::admission::origin::GATEWAY_ANSWER_DEADLINE_HEADER;
use rtdb_session::feeds::{AdapterReadDelivery, AdapterReadGrant};
use rtdb_session::node_runtime::{Database, Node};
use rtdb_value::error::Anomaly;
use tonic::{
    Request, Response, Status, Streaming,
    body::Body,
    metadata::MetadataMap,
    server::{Grpc, NamedService, ServerStreamingService, StreamingService, UnaryService},
    transport::Channel,
};
use tonic_prost::ProstCodec;
use tower::Service;

use crate::adapter::{
    AdapterCall, AdapterChangesRoute, AdapterEraseRoute, AdapterHandoffRoute, AdapterHoldRoute, AdapterIngress,
    AdapterReadCall, AdapterRoute, AdapterSubmitRoute, AdapterWriteCall, AdmittedChanges, AdmittedErase,
    AdmittedHandoff, AdmittedHold, AdmittedSubmit, NodeChanges, NodeErase, NodeHandoff, NodeHold, NodeRead,
    NodeSubmit, ReadAttachment, WriterPurpose, WriterTarget,
};

/// The largest request or reply message the service decodes or encodes.
pub const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;
type Replies<T> = BoxStream<'static, Result<T, Status>>;

/// The data routes one node serves, over its catalog's attachments.
#[derive(Clone)]
pub struct DataRoutes {
    pub read: Arc<dyn AdapterRoute<Database>>,
    pub submit: Arc<dyn AdapterSubmitRoute<Database>>,
    pub handoff: Arc<dyn AdapterHandoffRoute<Database>>,
    pub changes: Arc<dyn AdapterChangesRoute<Database>>,
    pub erase: Arc<dyn AdapterEraseRoute<Database>>,
    pub hold: Arc<dyn AdapterHoldRoute<Database>>,
    /// The batched directory reads (sealed changes, pending row dues, retained footprint, logical census); absent, they
    /// are refused `Unsupported`.
    pub heads: Option<Arc<dyn AdapterHeadsRoute>>,
    /// Present on a pool member: each request is routed by its `database` field, read locally and written on, or
    /// relayed to, the database's writer.
    pub ingress: Option<Arc<dyn AdapterIngress>>,
}

impl DataRoutes {
    /// Every route over the attachment's own database, with no directory reads and no pool ingress.
    pub fn node() -> Self {
        Self {
            read: Arc::new(NodeRead),
            submit: Arc::new(NodeSubmit),
            handoff: Arc::new(NodeHandoff::default()),
            changes: Arc::new(NodeChanges),
            erase: Arc::new(NodeErase),
            hold: Arc::new(NodeHold),
            heads: None,
            ingress: None,
        }
    }
}

struct Inner {
    node: Node,
    routes: DataRoutes,
}

/// The passive tonic service of `rtdb.data.v1.Data`. The listener serves it only behind its admission
/// ([`rtdb_session::admission::grpc::AdmissionLayer::admit`]).
#[derive(Clone)]
pub struct DataService(Arc<Inner>);

impl DataService {
    pub fn new(node: Node, routes: DataRoutes) -> Self {
        Self(Arc::new(Inner { node, routes }))
    }
}

impl NamedService for DataService {
    const NAME: &'static str = data_paths::SERVICE;
}

impl AdmittedRoutes for DataService {
    fn route(path: &str) -> Option<Route> {
        match path {
            data_paths::SUBMIT | data_paths::ERASE_STATUS | data_paths::HOLD | data_paths::UNHOLD | data_paths::HANDOFF => {
                Some(Route::Writer)
            }
            data_paths::READ | data_paths::CHANGES | data_paths::SEALED_CHANGES | data_paths::PENDING_ROW_DUES
            | data_paths::RETAINED_FOOTPRINT | data_paths::LOGICAL_CENSUS | data_paths::CAPABILITIES => Some(Route::Ordinary),
            _ => None,
        }
    }

    fn refusal(status: Status) -> Status {
        status_from_external(status, RefusalEffect::NotApplied)
    }
}

/// What keeps a call's database in place while the call runs: pool ingress's writer hold and the node's active-call
/// hold.
struct Held {
    _ingress: Option<Box<dyn Send + Sync>>,
    _active: Option<Box<dyn Send + Sync>>,
}

/// Where an admitted writer call runs.
enum Placed {
    /// On this node's catalog attachment, bound to the call.
    Here(AdapterWriteCall<Database>, Held),
    /// On the writer's node, over the peer relay.
    Peer(Box<dyn rtdb_cell::peer::Transport>),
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
fn handoff(admitted: &Admitted, grant: DeliveryGrant, cutoff: Option<DeliveryCutoff>) -> Result<(), Status> {
    admitted.connection().egress.admit(grant, cutoff).map_err(pre)
}

/// The request `message` relayed to the writer's node, under the caller's own credentials.
fn relayed<T>(metadata: &MetadataMap, message: T) -> Request<T> {
    let mut request = Request::new(message);
    for header in ["authorization", rtdb_auth::CAPABILITY_CHAIN_HEADER] {
        if let Some(value) = metadata.get(header) {
            request.metadata_mut().insert(header, value.clone());
        }
    }
    request
}

/// A data client over the peer relay to the writer's node.
async fn relay(peer: Box<dyn rtdb_cell::peer::Transport>) -> Result<DataClient<Channel>, Status> {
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
    Ok(DataClient::new(channel).max_decoding_message_size(MAX_MESSAGE_BYTES).max_encoding_message_size(MAX_MESSAGE_BYTES))
}

fn relayed_reply<T>(reply: Result<Result<Response<T>, Status>, Status>) -> Result<Response<T>, Status> {
    reply?.map_err(|error| status_from_external(error, RefusalEffect::MayHaveApplied))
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

/// The purpose a submit session refused `rtdb/suspended` at its Serving wake retries its writer with: erasure iff its
/// first submit, lowered as the writer lowers it, asks only erasure by the one classification the writer admits by
/// ([`rtdb_tx::adapter_request::erases_only`]), and otherwise none, so the refusal stands: a suspended database is woken
/// for every erasure it would record and never for a write. A submit that does not lower asks more.
fn suspended_submit_purpose(request: &SubmitRequest) -> Option<WriterPurpose> {
    let (ops, alternative) = lower_submit_branches(request).ok()?;
    rtdb_tx::adapter_request::erases_only(&ops, alternative.as_ref()).then_some(WriterPurpose::Erasure)
}

impl DataService {
    fn routes(&self) -> &DataRoutes {
        &self.0.routes
    }

    /// The call, not yet bound to a database, under the admitted principal and the request's writer epoch.
    fn unbound(&self, admitted: &Admitted, writer_epoch: Option<u64>) -> AdapterCall<()> {
        AdapterCall::unbound(
            self.0.node.monotonic(),
            Arc::clone(self.0.node.clock()),
            Arc::clone(admitted.principal()),
            admitted.cancellation().clone(),
            writer_epoch,
        )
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
                        _ => "The capability does not grant write access",
                    }));
                }
            }
            None => {
                principal.authorize_right(name, needed).map_err(pre)?;
                if self.routes().ingress.is_none() && needed != Right::Read {
                    principal.authorize_right(name, Right::Read).map_err(pre)?;
                }
            }
        }
        if let Some(ingress) = &self.routes().ingress {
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
    fn attachment(&self, admitted: &Admitted, name: &str, ingress: Option<Box<dyn Send + Sync>>) -> Result<(Arc<Database>, Held), Status> {
        // A name with no open database here was dropped or moved: the caller re-resolves it (SPEC §9.2).
        let database = self.0.node.catalog().database(name)
            .map_err(|_| pre(Anomaly::gone(format!("No open database is named {name} here"))))?;
        let held = Held { _ingress: ingress, _active: self.0.node.hold_active_call(&database) };
        self.check(admitted, &database, RefusalEffect::NotApplied)?;
        Ok((database, held))
    }

    /// The call still serves `database`: its principal is still provisioned on it, a capability is unexpired, the call
    /// is live, and the catalog still attaches it.
    fn check(&self, admitted: &Admitted, database: &Arc<Database>, effect: RefusalEffect) -> Result<(), Status> {
        rtdb_session::check_attachment(admitted.principal(), database, &self.0.node, admitted.cancellation())
            .map_err(|error| status_from_anomaly(error, effect))
    }

    fn check_read(&self, admitted: &Admitted, database: &ReadAttachment<Database>) -> Result<(), Status> {
        match database.catalog() {
            Some(database) => self.check(admitted, database, RefusalEffect::NotApplied),
            None => Ok(()),
        }
    }

    /// The call bound to the database it reads: through pool ingress, a reader of it; otherwise this node's catalog
    /// attachment.
    async fn reader(&self, admitted: &Admitted, name: &str, writer_epoch: Option<u64>) -> Result<(AdapterReadCall<Database>, Held), Status> {
        self.admit(admitted, name, Right::Read)?;
        let (database, held) = match &self.routes().ingress {
            Some(ingress) => {
                let reader = ingress.reader(name, admitted.principal()).await.map_err(pre)?;
                (ReadAttachment::Reader(reader), Held { _ingress: None, _active: None })
            }
            None => {
                let (database, held) = self.attachment(admitted, name, None)?;
                (ReadAttachment::Catalog(database), held)
            }
        };
        let call = self.unbound(admitted, writer_epoch).bind(database, Right::Read).map_err(pre)?;
        Ok((call, held))
    }

    /// Where a writer call runs: through pool ingress, on the writer's node (this one, or relayed), woken for `purpose`;
    /// otherwise on this node's catalog attachment.
    async fn writer(
        &self, admitted: &Admitted, name: &str, writer_epoch: Option<u64>, needed: Right, purpose: WriterPurpose,
    ) -> Result<Placed, Status> {
        self.admit(admitted, name, needed)?;
        let (database, held) = match &self.routes().ingress {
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
    fn heads(&self, admitted: &Admitted, writer_epoch: Option<u64>) -> Result<Box<dyn HeadsBackend>, Status> {
        let route = self.routes().heads.as_ref()
            .ok_or_else(|| unsupported_status("data.directory", "Data directory reads are not served on this listener"))?;
        Ok(route.bind(Arc::clone(admitted.principal()), writer_epoch))
    }

    async fn read(&self, request: Request<proto::ReadRequest>) -> Result<Response<Replies<proto::ReadReply>>, Status> {
        let admitted = Admitted::of(&request)?;
        let body = request.into_inner();
        let charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let (reading, held) = self.reader(&admitted, &body.database, body.writer_epoch).await?;
        let route = Arc::clone(&self.routes().read);
        let database = reading.attachment().clone();
        let bound = route.database_id(&reading);
        // The verb yields one checked page per reply. Its custody view goes to the same reply.
        let delivery = Arc::new(Mutex::new(None));
        let published_delivery = Arc::clone(&delivery);
        let scoped = reading.writer_epoch.is_some();
        let reading = Arc::new(reading);
        let mut replies = Box::pin(verbs::read(
            bound,
            move |request| async move {
                reading.bound_scope().await?;
                let read = match route.read(&reading, request).await {
                    Ok(read) => read,
                    Err(reason) => {
                        reading.bound_scope().await?;
                        return Err(reason);
                    }
                };
                let view = read.delivery;
                let chunks = read.chunks.then(move |chunk| {
                    let reading = Arc::clone(&reading);
                    let view = Arc::clone(&view);
                    let published_delivery = Arc::clone(&published_delivery);
                    async move {
                        let snapshot = reading.monotonic.now();
                        reading.bound_scope_after_snapshot(snapshot).await?;
                        let page = chunk?;
                        *published_delivery.lock().unwrap() = Some(view);
                        Ok(page)
                    }
                });
                Ok(Box::pin(chunks) as ReadStream)
            },
            body,
        )?);
        let first = next(&admitted, &mut replies, RefusalEffect::NotApplied).await?
            .ok_or_else(|| internal_status("Missing adapter read reply", RefusalEffect::NotApplied))?;
        let first_view = delivery.lock().unwrap().take();
        let (cutoff, first_grant) = match &first_view {
            Some(view) => {
                let grant = read_grant(&admitted, view.as_ref()).await?;
                let cutoff = admitted.routed_delivery().then(|| routed_answer_cutoff(
                    grant.transport().transport_deadline(), true, self.0.node.monotonic(), Arc::clone(self.0.node.clock()),
                )).flatten();
                (cutoff, Some(grant))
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
                service.check_read(&admitted, &database)?;
            }
            if let Some(grant) = first_grant {
                handoff(&admitted, grant.into_transport(), cutoff.clone())?;
            }
            yield first;
            while let Some(reply) = next(&admitted, &mut replies, RefusalEffect::NotApplied).await? {
                let view = delivery.lock().unwrap().take();
                if let Some(view) = view {
                    let grant = read_grant(&admitted, view.as_ref()).await?;
                    service.check_read(&admitted, &database)?;
                    handoff(&admitted, grant.into_transport(), cutoff.clone())?;
                }
                yield reply;
            }
        });
        let mut response = Response::new(replies);
        *response.metadata_mut() = metadata;
        Ok(response)
    }

    async fn changes(&self, request: Request<proto::ChangesRequest>) -> Result<Response<proto::ChangesReply>, Status> {
        let admitted = Admitted::of(&request)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let (reading, _held) = self.reader(&admitted, &body.database, body.writer_epoch).await?;
        let route = Arc::clone(&self.routes().changes);
        let bound = route.database_id(&reading);
        let backend = AdmittedChanges { call: reading, route, pool: self.routes().ingress.is_some() };
        let reply = run(&admitted, verbs::changes(bound, &backend, body), RefusalEffect::NotApplied).await??;
        self.check_read(&admitted, backend.call.attachment())?;
        Ok(Response::new(reply))
    }

    async fn hold(&self, request: Request<proto::HoldRequest>) -> Result<Response<proto::HoldReply>, Status> {
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let (call, _held) = match self.writer(&admitted, &body.database, None, Right::Write, WriterPurpose::Serving).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = relay(peer).await?;
                return relayed_reply(run(&admitted, client.hold(relayed(&metadata, body)), RefusalEffect::MayHaveApplied).await);
            }
        };
        let route = Arc::clone(&self.routes().hold);
        let bound = route.database_id(&call);
        let backend = AdmittedHold { call, route };
        let answered = run(&admitted, verbs::hold(bound, &backend, body), RefusalEffect::MayHaveApplied).await??;
        self.check(&admitted, backend.call.attachment(), RefusalEffect::MayHaveApplied)?;
        Ok(Response::new(answered.reply))
    }

    async fn unhold(&self, request: Request<proto::UnholdRequest>) -> Result<Response<proto::UnholdReply>, Status> {
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let (call, _held) = match self.writer(&admitted, &body.database, None, Right::Write, WriterPurpose::Serving).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = relay(peer).await?;
                return relayed_reply(run(&admitted, client.unhold(relayed(&metadata, body)), RefusalEffect::MayHaveApplied).await);
            }
        };
        let route = Arc::clone(&self.routes().hold);
        let bound = route.database_id(&call);
        let backend = AdmittedHold { call, route };
        let answered = run(&admitted, verbs::unhold(bound, &backend, body), RefusalEffect::MayHaveApplied).await??;
        self.check(&admitted, backend.call.attachment(), RefusalEffect::MayHaveApplied)?;
        Ok(Response::new(answered.reply))
    }

    async fn handoff(&self, request: Request<proto::HandoffRequest>) -> Result<Response<proto::HandoffReply>, Status> {
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let (call, _held) = match self.writer(&admitted, &body.database, None, Right::HandoffWriter, WriterPurpose::Serving).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = relay(peer).await?;
                return relayed_reply(run(&admitted, client.handoff(relayed(&metadata, body)), RefusalEffect::MayHaveApplied).await);
            }
        };
        let route = Arc::clone(&self.routes().handoff);
        let bound = route.database_id(&call);
        let backend = AdmittedHandoff { call, route };
        let answered = run(&admitted, verbs::handoff(bound, &backend, body), RefusalEffect::MayHaveApplied).await??;
        self.check(&admitted, backend.call.attachment(), RefusalEffect::MayHaveApplied)?;
        Ok(Response::new(answered.reply))
    }

    async fn erase_status(&self, request: Request<proto::EraseStatusRequest>) -> Result<Response<proto::EraseStatusReply>, Status> {
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        // An erase status under the database's own authority wakes a parked database for erasure; one bound to a writer
        // epoch asks the serving writer.
        let purpose = if body.writer_epoch.is_none() { WriterPurpose::Erasure } else { WriterPurpose::Serving };
        let (call, _held) = match self.writer(&admitted, &body.database, body.writer_epoch, Right::Write, purpose).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = relay(peer).await?;
                return relayed_reply(run(&admitted, client.erase_status(relayed(&metadata, body)), RefusalEffect::MayHaveApplied).await);
            }
        };
        let route = Arc::clone(&self.routes().erase);
        let bound = route.database_id(&call);
        let backend = AdmittedErase { call, route };
        let reply = run(&admitted, verbs::erase_status(bound, &backend, body), RefusalEffect::MayHaveApplied).await??;
        self.check(&admitted, backend.call.attachment(), RefusalEffect::MayHaveApplied)?;
        Ok(Response::new(reply))
    }

    /// One submit session. Its first request binds the session's database and writer epoch; a later request naming
    /// others is refused `InvalidRequest`. Replies follow request order, and the session ends after a session-ending
    /// refusal.
    async fn submit(&self, request: Request<Streaming<SubmitRequest>>) -> Result<Response<Replies<proto::SubmitReply>>, Status> {
        let admitted = Admitted::of(&request)?;
        let (metadata, _, mut requests) = request.into_parts();
        let Some(first) = run(&admitted, requests.message(), RefusalEffect::NotApplied).await?
            .map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?
        else {
            return Ok(Response::new(futures::stream::empty().boxed()));
        };
        let (name, writer_epoch) = (first.database.clone(), first.writer_epoch);
        self.admit(&admitted, &name, Right::Write)?;
        let (database, held) = match &self.routes().ingress {
            Some(ingress) => {
                let target = match ingress.writer(&name, admitted.principal(), admitted.origin(), WriterPurpose::Serving).await {
                    // A parked suspended database refuses a Serving wake. A submit session under the database's own
                    // authority whose first submit asks only erasure wakes it for erasure instead: a suspension never
                    // blocks the right to erasure. Its writer admits each submit by its own kind, so a later write is
                    // still refused; a first submit that asks more keeps the refusal, and nothing wakes for a write.
                    Err(error) if error.code == rtdb_value::error::SUSPENDED && writer_epoch.is_none() => {
                        match suspended_submit_purpose(&first) {
                            Some(purpose) => ingress.writer(&name, admitted.principal(), admitted.origin(), purpose).await,
                            None => Err(error),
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
        let call = self.unbound(&admitted, writer_epoch).bind(database, Right::Write).map_err(pre)?;
        let route = Arc::clone(&self.routes().submit);
        let binding = run(&admitted, async {
            call.bound_scope().await?;
            let binding = route.bind_writer(&call).await;
            call.bound_scope().await?;
            let binding = binding?;
            match call.writer_epoch {
                Some(epoch) if epoch != binding.epoch.0 => {
                    Err(Reason::Fenced(proto::refusal::Fenced { epoch: Some(binding.epoch.0) }))
                }
                _ => Ok(binding),
            }
        }, RefusalEffect::NotApplied).await?;
        let database = Arc::clone(call.attachment());
        let mut session = verbs::SubmitSession::new(AdmittedSubmit { call, route, binding });
        let service = self.clone();
        let replies: Replies<proto::SubmitReply> = Box::pin(async_stream::try_stream! {
            let _held = held;
            // The submit read ahead to bind the session goes first.
            let mut pending = Some(first);
            loop {
                let request = match pending.take() {
                    Some(request) => request,
                    None => match run(&admitted, requests.message(), RefusalEffect::NotApplied).await?
                        .map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?
                    {
                        Some(request) => request,
                        None => break,
                    },
                };
                if request.database != name || request.writer_epoch != writer_epoch {
                    Err(invalid_request_status("A submit session names one database and writer epoch"))?;
                }
                let wire_bytes = request.encoded_len();
                let _charged = charge(admitted.memory(), wire_bytes, 32)?;
                let submitted = run(&admitted, session.submit(request, wire_bytes), RefusalEffect::MayHaveApplied).await??;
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
        &self, admitted: Admitted, peer: Box<dyn rtdb_cell::peer::Transport>, metadata: MetadataMap, first: SubmitRequest,
        mut requests: Streaming<SubmitRequest>,
    ) -> Result<Response<Replies<proto::SubmitReply>>, Status> {
        let mut client = relay(peer).await?;
        let forwarded = async_stream::stream! {
            yield first;
            while let Ok(Some(request)) = requests.message().await {
                yield request;
            }
        };
        let replies = relayed_reply(run(&admitted, client.submit(relayed(&metadata, forwarded)), RefusalEffect::MayHaveApplied).await)?;
        let replies: Replies<proto::SubmitReply> = Box::pin(replies.into_inner().map(move |reply| {
            let _admitted = &admitted;
            reply.map_err(|error| status_from_external(error, RefusalEffect::MayHaveApplied))
        }));
        Ok(Response::new(replies))
    }

    async fn sealed_changes(&self, request: Request<proto::SealedChangesRequest>) -> Result<Response<proto::SealedChangesReply>, Status> {
        let admitted = Admitted::of(&request)?;
        read_right(&admitted)?;
        let body = request.into_inner();
        let backend = self.heads(&admitted, body.writer_epoch)?;
        Ok(Response::new(run(&admitted, verbs::sealed_changes(&backend, body), RefusalEffect::NotApplied).await??))
    }

    async fn pending_row_dues(&self, request: Request<proto::PendingRowDuesRequest>) -> Result<Response<proto::PendingRowDuesReply>, Status> {
        let admitted = Admitted::of(&request)?;
        read_right(&admitted)?;
        let body = request.into_inner();
        let backend = self.heads(&admitted, body.writer_epoch)?;
        Ok(Response::new(run(&admitted, verbs::pending_row_dues(&backend, body), RefusalEffect::NotApplied).await??))
    }

    async fn retained_footprint(&self, request: Request<proto::RetainedFootprintRequest>) -> Result<Response<proto::RetainedFootprintReply>, Status> {
        let admitted = Admitted::of(&request)?;
        let body = request.into_inner();
        let backend = self.heads(&admitted, None)?;
        Ok(Response::new(run(&admitted, verbs::retained_footprint(&backend, body), RefusalEffect::NotApplied).await??))
    }

    async fn logical_census(&self, request: Request<proto::LogicalCensusRequest>) -> Result<Response<proto::LogicalCensusReply>, Status> {
        let admitted = Admitted::of(&request)?;
        let body = request.into_inner();
        let backend = self.heads(&admitted, None)?;
        Ok(Response::new(run(&admitted, verbs::logical_census(&backend, body), RefusalEffect::NotApplied).await??))
    }

    async fn capabilities(&self, request: Request<proto::Empty>) -> Result<Response<proto::Capabilities>, Status> {
        Admitted::of(&request)?;
        Ok(Response::new(verbs::capabilities()))
    }
}

/// The answer to a path this service does not serve.
fn unimplemented() -> http::Response<Body> {
    status_from_external(Status::unimplemented("Unknown rtdb.data.v1.Data method"), RefusalEffect::NotApplied).into_http()
}

macro_rules! unary {
    ($service:expr, $request:expr, $handler:ident, $req:ty, $reply:ty) => {{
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
            let mut grpc = Grpc::new(ProstCodec::default())
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_MESSAGE_BYTES);
            Ok(grpc.unary(Method(service), request).await)
        })
    }};
}

impl Service<http::Request<Body>> for DataService {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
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
                    let mut grpc = Grpc::new(ProstCodec::default())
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
                    let mut grpc = Grpc::new(ProstCodec::default())
                        .max_decoding_message_size(MAX_MESSAGE_BYTES)
                        .max_encoding_message_size(MAX_MESSAGE_BYTES);
                    Ok(grpc.streaming(Method(service), request).await)
                })
            }
            data_paths::CHANGES => unary!(service, request, changes, proto::ChangesRequest, proto::ChangesReply),
            data_paths::SEALED_CHANGES => {
                unary!(service, request, sealed_changes, proto::SealedChangesRequest, proto::SealedChangesReply)
            }
            data_paths::PENDING_ROW_DUES => {
                unary!(service, request, pending_row_dues, proto::PendingRowDuesRequest, proto::PendingRowDuesReply)
            }
            data_paths::HOLD => unary!(service, request, hold, proto::HoldRequest, proto::HoldReply),
            data_paths::UNHOLD => unary!(service, request, unhold, proto::UnholdRequest, proto::UnholdReply),
            data_paths::HANDOFF => unary!(service, request, handoff, proto::HandoffRequest, proto::HandoffReply),
            data_paths::ERASE_STATUS => {
                unary!(service, request, erase_status, proto::EraseStatusRequest, proto::EraseStatusReply)
            }
            data_paths::RETAINED_FOOTPRINT => {
                unary!(service, request, retained_footprint, proto::RetainedFootprintRequest, proto::RetainedFootprintReply)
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
    fn writer_rpcs_admit_as_writer_calls_and_every_other_data_rpc_as_an_ordinary_call() {
        for path in [data_paths::SUBMIT, data_paths::ERASE_STATUS, data_paths::HOLD, data_paths::UNHOLD, data_paths::HANDOFF] {
            assert_eq!(DataService::route(path), Some(Route::Writer), "{path}");
        }
        for path in [
            data_paths::READ, data_paths::CHANGES, data_paths::SEALED_CHANGES, data_paths::PENDING_ROW_DUES,
            data_paths::RETAINED_FOOTPRINT, data_paths::LOGICAL_CENSUS, data_paths::CAPABILITIES,
        ] {
            assert_eq!(DataService::route(path), Some(Route::Ordinary), "{path}");
        }
        assert_eq!(DataService::route("/rtdb.data.v1.Data/NoSuchMethod"), None);
        assert_eq!(DataService::route("/rtdb.cell.v1.Cell/Heads"), None);
    }

    #[test]
    fn an_unknown_data_method_is_unimplemented_with_a_typed_refusal() {
        let response = unimplemented();
        let code = response.headers().get("grpc-status").expect("grpc-status");
        assert_eq!(code, (tonic::Code::Unimplemented as i32).to_string().as_str());
        assert!(response.headers().contains_key("grpc-status-details-bin"), "the refusal rides in the status details");
    }

    fn erase() -> SubmitRequest {
        SubmitRequest {
            database_id: rtdb_cell_api::protocol::DatabaseId([9; 16]).to_wire(),
            mutations: vec![proto::Mutation {
                op: Some(proto::mutation::Op::Erase(proto::EraseUnits {
                    units: vec![bytes::Bytes::from_static(b"subject")],
                    permit_digest: bytes::Bytes::from_static(&[7; 32]),
                    hold: None,
                })),
            }],
            ..Default::default()
        }
    }

    /// Pool ingress retries a submit session refused `rtdb/suspended` with an erasure wake only when its first submit
    /// asks only erasure; a write or a mixed submit keeps the refusal.
    #[test]
    fn a_suspended_submit_session_wakes_for_erasure_only_on_an_erase_only_first_submit() {
        assert_eq!(suspended_submit_purpose(&erase()), Some(WriterPurpose::Erasure));
        let mut mixed = erase();
        mixed.mutations.push(proto::Mutation { op: Some(proto::mutation::Op::Delete(proto::RowId::default())) });
        assert_eq!(suspended_submit_purpose(&mixed), None, "an erase beside a delete is a write");
        let write = SubmitRequest { mutations: vec![mixed.mutations[1].clone()], ..erase() };
        assert_eq!(suspended_submit_purpose(&write), None, "a write never wakes a suspended database");
        assert_eq!(suspended_submit_purpose(&SubmitRequest::default()), None, "a submit with no mutation erases nothing");
    }

    /// The defect 8638548935 left: a submit with no primary mutation whose alternative erases only is the erasure kind
    /// at the writer (`transact_kind`), so pool ingress must wake a parked suspended database for it, or the suspension
    /// refuses an erasure it would record.
    #[test]
    fn an_erase_only_alternative_with_no_primary_mutation_wakes_a_suspended_database_for_erasure() {
        let table = proto::Table { schema: "public".into(), name: "notes".into() };
        let absent = proto::Guard { guard: Some(proto::guard::Guard::Absent(proto::Predicate {
            table: Some(table.clone()), places: vec![bytes::Bytes::from_static(b"tenant")], ..Default::default()
        })) };
        let alternative = |on_false| SubmitRequest {
            mutations: Vec::new(),
            alternative: Some(proto::Alternative {
                condition: Some(proto::alternative::Condition::Guards(proto::AssertionGroup { guards: vec![absent.clone()] })),
                on_false,
            }),
            ..erase()
        };
        assert_eq!(suspended_submit_purpose(&alternative(erase().mutations)), Some(WriterPurpose::Erasure));
        let delete = proto::Mutation { op: Some(proto::mutation::Op::Delete(proto::RowId {
            table: Some(table), id: bytes::Bytes::from_static(b"a"), place: bytes::Bytes::from_static(b"tenant"),
        })) };
        assert_eq!(suspended_submit_purpose(&alternative(vec![delete])), None, "an alternative that writes never wakes it");
        assert_eq!(suspended_submit_purpose(&alternative(Vec::new())), None, "a submit with no mutation erases nothing");
    }
}
