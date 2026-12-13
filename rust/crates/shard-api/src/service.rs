//! The tonic service `rtdb.shard.v1.ShardPort` over [`HomeEndpoint`].
//!
//! One [`ShardService`] serves one accepted peer connection, whose caller the host identified from its certificate
//! ([`CallerRole`]). A call the role may not make is refused before it reaches home; a shard writer's call that names
//! another shard is refused in-band [`FORBIDDEN`]. The reply’s error field carries Home's typed refusal kind.
//! A gRPC transport failure signals a lost call.

use std::{
    convert::Infallible,
    future::Future,
    marker::PhantomData,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use prost::{Message, bytes::Buf};
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::{Version, WriterEpoch}, error::{Anomaly, Result}};
use rtdb_wire::{error_codec::encode_anomaly, shard::v1 as pb};
use rtdb_shard::{CallKey, HomeEndpoint, HomeSide, Report, TurnCheckAsk, peer_lost};
use tokio::io::{AsyncRead, AsyncWrite};
use tonic::{
    Request, Response, Status,
    body::Body,
    codec::{Codec, DecodeBuf, Decoder},
    server::{Grpc, NamedService, UnaryService},
};
use tonic_prost::{ProstCodec, ProstDecoder, ProstEncoder};
use tower::Service;

use crate::{
    client::{Duplex, Link},
    codec,
    errors::{FORBIDDEN, MALFORMED},
    paths,
    wire::Wire,
};

/// The largest request or reply the service decodes or encodes: a grant carries the globals and frames since the shard's
/// last, and a mail batch a participant's whole share.
pub const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

/// Who is calling, from the certificate of the connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallerRole {
    /// A follower or a feed on a pool node, and a pool member that dials with no seat: it reads home, asks for a Mark and a
    /// registration, and holds a read lease (`FOLLOWER_CALLS`); it never writes, adopts, publishes or grants.
    Follower,
    /// The writer of one shard, for which it makes every call.
    Shard(ShardId),
}

impl CallerRole {
    fn allows(self, path: &str) -> bool {
        match self {
            Self::Shard(_) => true,
            Self::Follower => paths::FOLLOWER_CALLS.contains(&path),
        }
    }

    fn owns(self, shard: u32) -> Result<()> {
        match self {
            Self::Shard(own) if own.0 == shard => Ok(()),
            _ => Err(Anomaly::from_code(FORBIDDEN, format!("This peer does not write shard {shard}"))),
        }
    }
}

/// The passive tonic service of `rtdb.shard.v1.ShardPort` for one connection.
#[derive(Clone)]
pub struct ShardService {
    endpoint: Arc<HomeEndpoint>,
    role: CallerRole,
}

impl ShardService {
    pub fn new(endpoint: Arc<HomeEndpoint>, role: CallerRole) -> Self { Self { endpoint, role } }
}

impl NamedService for ShardService {
    const NAME: &'static str = paths::SERVICE;
}

/// Serves `stream`, one accepted connection of a peer the host identified as `role`, until it closes.
pub async fn serve_connection<S>(endpoint: Arc<HomeEndpoint>, role: CallerRole, stream: S) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let incoming = tokio_stream::once(Ok::<_, std::io::Error>(Link::new(Box::new(stream) as Box<dyn Duplex>)));
    tonic::transport::Server::builder()
        .add_service(ShardService::new(endpoint, role))
        .serve_with_incoming(incoming)
        .await
        .map_err(|error| peer_lost(error.to_string()))
}

/// Serves only the existing Mark request on an already seated single-log Home.
pub async fn serve_idle_owner_time<S, Ask, Answer>(ask: Ask, stream: S) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    Ask: Fn(Version) -> Answer + Clone + Send + Sync + 'static,
    Answer: Future<Output = Result<Option<Version>>> + Send + 'static,
{
    #[derive(Clone)]
    struct IdleOwner<Ask>(Ask);

    impl<Ask> NamedService for IdleOwner<Ask> {
        const NAME: &'static str = paths::SERVICE;
    }

    impl<Ask, Answer> Service<http::Request<Body>> for IdleOwner<Ask>
    where
        Ask: Fn(Version) -> Answer + Clone + Send + Sync + 'static,
        Answer: Future<Output = Result<Option<Version>>> + Send + 'static,
    {
        type Response = http::Response<Body>;
        type Error = Infallible;
        type Future = BoxFuture<std::result::Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: http::Request<Body>) -> Self::Future {
            if request.uri().path() != paths::MARK {
                return Box::pin(async { Ok(Status::permission_denied("This Home serves owner time").into_http()) });
            }
            unary(self.0.clone(), request, |ask, q: pb::MarkRequest| async move {
                let w = ask(Version(q.through)).await?.map_or(0, |version| version.0);
                Ok(pb::MarkReply { w, error: None })
            })
        }
    }

    let incoming = tokio_stream::once(Ok::<_, std::io::Error>(Link::new(Box::new(stream) as Box<dyn Duplex>)));
    tonic::transport::Server::builder().add_service(IdleOwner(ask)).serve_with_incoming(incoming).await
        .map_err(|error| peer_lost(error.to_string()))
}

fn malformed(what: &str) -> Anomaly { Anomaly::from_code(MALFORMED, format!("A shard peer message names no {what}")) }

fn key(call: Option<&pb::Call>) -> Result<CallKey> {
    let call = call.ok_or_else(|| malformed("call key"))?;
    Ok(CallKey { id: call.id, after: call.after })
}

fn batch_of(batch: Option<&pb::FrameBatch>) -> Result<rtdb_shard::FrameBatch> {
    codec::batch_from(batch.ok_or_else(|| malformed("batch"))?)
}

async fn grant(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::GrantRequest) -> Result<pb::GrantReply> {
    let ask = codec::grant_ask_from(q.ask.as_ref().ok_or_else(|| malformed("ask"))?)?;
    role.owns(ask.shard.0)?;
    let granted = endpoint.grant(key(q.key.as_ref())?, ask).await?;
    Ok(pb::GrantReply { granted: granted.as_ref().map(codec::granted).transpose()?, ..pb::GrantReply::default() })
}

/// A report is the shard's own: one that names a batch of another shard is refused before home applies any.
fn owned_reports(role: &CallerRole, reports: &[Report]) -> Result<()> {
    for report in reports {
        let named = match report {
            Report::Refused(batch) => std::slice::from_ref(batch),
            Report::Remail(batches) | Report::LostMail(batches) => batches.as_slice(),
            Report::Landed { .. } | Report::Release(_) | Report::Lost(_) => &[][..],
        };
        for batch in named {
            role.owns(batch.shard.0)?;
        }
    }
    Ok(())
}

async fn grant_batch(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::GrantBatchRequest) -> Result<pb::GrantBatchReply> {
    let ask = codec::grant_ask_from(q.ask.as_ref().ok_or_else(|| malformed("ask"))?)?;
    role.owns(ask.shard.0)?;
    let reports = codec::reports_from(&q.reports)?;
    owned_reports(&role, &reports)?;
    let answer = endpoint.grant_batch(key(q.key.as_ref())?, ask, reports).await?;
    codec::batch_granted(&answer)
}

async fn submit_batch(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::SubmitBatchRequest) -> Result<pb::SubmitBatchReply> {
    let batch = batch_of(q.batch.as_ref())?;
    role.owns(batch.shard.0)?;
    let reports = codec::reports_from(&q.reports)?;
    owned_reports(&role, &reports)?;
    let answer = endpoint.submit_batch(batch, reports).await?;
    codec::submit_answer(&answer)
}

async fn grant_xact(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::XactGrantRequest) -> Result<pb::GrantReply> {
    let wire = q.ask.as_ref().ok_or_else(|| malformed("ask"))?;
    role.owns(wire.shard)?;
    let call = key(q.key.as_ref())?;
    if wire.erase_turn.is_some() {
        let ask = codec::erase_xact_ask_from(wire)?;
        return codec::erase_grant(endpoint.grant_erase_xact(call, ask).await?);
    }
    let ask = codec::xact_ask_from(wire)?;
    let granted = endpoint.grant_xact(call, ask).await?;
    Ok(pb::GrantReply { granted: granted.as_ref().map(codec::granted).transpose()?, ..pb::GrantReply::default() })
}

async fn ask_erase_turn(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::AskEraseTurnRequest) -> Result<pb::EraseTurnReply> {
    role.owns(q.shard)?;
    let call = key(q.key.as_ref())?;
    if call.id == 0 || call.after != 0 {
        return Err(malformed("independent erase turn key"));
    }
    let ask = codec::ask_erase_turn_from(q)?;
    Ok(codec::erase_turn_answer(endpoint.ask_erase_turn(call, ask).await?))
}

async fn await_erase_turn(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::AwaitEraseTurnRequest) -> Result<pb::EraseTurnReply> {
    role.owns(q.shard)?;
    Ok(codec::erase_turn_answer(endpoint.await_erase_turn(codec::await_erase_turn_from(q)?).await?))
}

async fn withdraw_erase_turn(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::AwaitEraseTurnRequest) -> Result<pb::Done> {
    role.owns(q.shard)?;
    endpoint.withdraw_erase_turn(codec::await_erase_turn_from(q)?).await?;
    Ok(pb::Done::default())
}

async fn xact_ready(endpoint: Arc<HomeEndpoint>, q: pb::VersionRequest) -> Result<pb::Done> {
    endpoint.xact_ready(Version(q.v)).await?;
    Ok(pb::Done::default())
}

async fn xact_end(endpoint: Arc<HomeEndpoint>, q: pb::VersionRequest) -> Result<pb::XactEndReply> {
    Ok(codec::end(endpoint.xact_end(Version(q.v)).await?))
}

async fn forwarded(endpoint: Arc<HomeEndpoint>, q: pb::ForwardedRequest) -> Result<pb::ForwardedReply> {
    codec::forwarded(&endpoint.forwarded(ShardId(q.shard), Version(q.after), Version(q.globals_after)).await?)
}

async fn stream_round(endpoint: Arc<HomeEndpoint>, q: pb::StreamRoundRequest) -> Result<pb::StreamRoundReply> {
    Ok(codec::round(endpoint.stream_round(ShardId(q.shard), q.epoch, WriterEpoch(q.home_epoch)).await?))
}

async fn completeness(endpoint: Arc<HomeEndpoint>, q: pb::CompletenessRequest) -> Result<pb::CompletenessReply> {
    Ok(pb::CompletenessReply { complete: endpoint.completeness(ShardId(q.shard), Version(q.through)).await?, error: None })
}

async fn mark(endpoint: Arc<HomeEndpoint>, q: pb::MarkRequest) -> Result<pb::MarkReply> {
    let principal = q.principal.as_deref().map(|digest| digest.try_into().map_err(|_| malformed("valid Mark principal"))).transpose()?;
    Ok(pb::MarkReply { w: endpoint.mark(Version(q.through), principal).await?.0, error: None })
}

async fn register(endpoint: Arc<HomeEndpoint>, q: pb::RegisterRequest) -> Result<pb::RegisterReply> {
    Ok(codec::registration(endpoint.register(q.held).await?))
}

async fn attach(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::AttachRequest) -> Result<pb::Done> {
    role.owns(q.shard)?;
    endpoint.attach_database(ShardId(q.shard), codec::database(&q.database)?).await?;
    Ok(pb::Done::default())
}

async fn home_epoch(endpoint: Arc<HomeEndpoint>) -> Result<pb::HomeEpochReply> {
    Ok(pb::HomeEpochReply { epoch: endpoint.home_epoch().await?.0, error: None })
}

async fn ack_holds(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::ShardRequest) -> Result<pb::AckHoldsReply> {
    role.owns(q.shard)?;
    Ok(pb::AckHoldsReply { acked: endpoint.ack_holds(ShardId(q.shard)).await?, error: None })
}

async fn handoff_trim(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::ShardRequest) -> Result<pb::HandoffTrimReply> {
    role.owns(q.shard)?;
    let blocked = endpoint.handoff_trim_blocked(ShardId(q.shard)).await?;
    Ok(pb::HandoffTrimReply { blocked, error: None })
}

async fn take_read_lease(endpoint: Arc<HomeEndpoint>, q: pb::TakeReadLeaseRequest) -> Result<pb::ReadLeaseReply> {
    let shards = q.shards.into_iter().map(ShardId).collect();
    Ok(codec::read_lease(endpoint.take_read_lease(shards, Version(q.at)).await?))
}

async fn renew_read_lease(endpoint: Arc<HomeEndpoint>, q: pb::ReadLeaseIdRequest) -> Result<pb::ReadLeaseReply> {
    Ok(codec::read_lease(endpoint.renew_read_lease(q.id).await?))
}

async fn release_read_lease(endpoint: Arc<HomeEndpoint>, q: pb::ReadLeaseIdRequest) -> Result<pb::Done> {
    endpoint.release_read_lease(q.id).await?;
    Ok(pb::Done::default())
}


async fn reserve(endpoint: Arc<HomeEndpoint>, q: pb::ReserveRequest) -> Result<pb::ReserveReply> {
    Ok(codec::reserve_reply(&endpoint.reserve(codec::reserve_ask(&q)?).await?))
}

async fn check_turn(endpoint: Arc<HomeEndpoint>, q: pb::CheckTurnRequest) -> Result<pb::CheckTurnReply> {
    let (database, principal, turn, now) = codec::check_ask_from(&q)?;
    codec::check_reply(&endpoint.check_turn(TurnCheckAsk { database, principal, turn: &turn, now }).await?)
}

async fn end_turn(endpoint: Arc<HomeEndpoint>, q: pb::EndTurnRequest) -> Result<pb::Done> {
    let ticket = codec::ticket_from(q.ticket.as_ref().ok_or_else(|| malformed("ticket"))?)?;
    endpoint.finish_turn(&ticket).await?;
    Ok(pb::Done::default())
}

async fn cut_time(endpoint: Arc<HomeEndpoint>, q: pb::CutTimeRequest) -> Result<pb::CutTimeReply> {
    let time = endpoint.cut_time(Version(q.at)).await?;
    Ok(pb::CutTimeReply { known: time.is_some(), time: time.map_or(0, |time| time.0), error: None })
}

async fn custody_firing(endpoint: Arc<HomeEndpoint>, q: pb::CustodyFiringRequest) -> Result<pb::CustodyFiringReply> {
    let custodian = q.custodian.as_deref().map(codec::database).transpose()?;
    let interest = uuid::Uuid::from_slice(&q.interest).map_err(|_| malformed("reaction interest"))?;
    let event = endpoint.custody_firing(custodian, interest, &q.place).await?;
    Ok(pb::CustodyFiringReply { held: event.is_some(), event: event.map_or_else(Vec::new, |event| event.as_bytes().to_vec()), error: None })
}

async fn certify_cut(endpoint: Arc<HomeEndpoint>) -> Result<pb::CertifyCutReply> {
    Ok(pb::CertifyCutReply { at: endpoint.certify_cut().await?.0, error: None })
}

async fn begin_trim(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::BeginTrimRequest) -> Result<pb::Done> {
    role.owns(q.shard)?;
    endpoint.begin_trim(ShardId(q.shard), q.epoch, Version(q.frontier)).await?;
    Ok(pb::Done::default())
}

async fn read_floor(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::ShardRequest) -> Result<pb::ReadFloorReply> {
    role.owns(q.shard)?;
    let floor = endpoint.read_floor(ShardId(q.shard)).await?;
    Ok(pb::ReadFloorReply { held: floor.is_some(), floor: floor.map_or(0, |v| v.0), error: None })
}

async fn owed(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::ShardRequest) -> Result<pb::OwedReply> {
    role.owns(q.shard)?;
    Ok(codec::owed(endpoint.owed(ShardId(q.shard)).await?))
}

async fn mail(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::ShardRequest) -> Result<pb::MailReply> {
    role.owns(q.shard)?;
    Ok(pb::MailReply { batches: codec::batches(&endpoint.mail(ShardId(q.shard)).await?)?, error: None })
}

async fn admit(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::AdmitRequest) -> Result<pb::Done> {
    let batch = batch_of(q.batch.as_ref())?;
    role.owns(batch.shard.0)?;
    endpoint.admit(&batch, q.on_behalf).await?;
    Ok(pb::Done::default())
}

async fn landed(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::LandedRequest) -> Result<pb::Done> {
    role.owns(q.shard)?;
    endpoint.landed(ShardId(q.shard), codec::committed_all_from(&q.frames)?, codec::versions_from(&q.released)).await?;
    Ok(pb::Done::default())
}

async fn refused(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::RefusedRequest) -> Result<pb::Done> {
    let batch = batch_of(q.batch.as_ref())?;
    role.owns(batch.shard.0)?;
    endpoint.refused(batch).await?;
    Ok(pb::Done::default())
}

async fn release(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::VersionsRequest) -> Result<pb::Done> {
    role.owns(q.shard)?;
    endpoint.release(ShardId(q.shard), codec::versions_from(&q.versions)).await?;
    Ok(pb::Done::default())
}

async fn lost(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::VersionsRequest) -> Result<pb::Done> {
    role.owns(q.shard)?;
    endpoint.lost(ShardId(q.shard), codec::versions_from(&q.versions)).await?;
    Ok(pb::Done::default())
}

async fn remail(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::BatchesRequest) -> Result<pb::Done> {
    role.owns(q.shard)?;
    endpoint.remail(ShardId(q.shard), codec::batches_from(&q.batches)?).await?;
    Ok(pb::Done::default())
}

async fn lost_mail(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::BatchesRequest) -> Result<pb::Done> {
    role.owns(q.shard)?;
    endpoint.lost_mail(ShardId(q.shard), codec::batches_from(&q.batches)?).await?;
    Ok(pb::Done::default())
}

async fn resolve_lost(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::ResolveLostRequest) -> Result<pb::Done> {
    role.owns(q.shard)?;
    endpoint.resolve_lost(ShardId(q.shard), codec::committed_all_from(&q.read)?, q.reported_above.map(Version)).await?;
    Ok(pb::Done::default())
}

async fn reopened(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::ReopenedRequest) -> Result<pb::Done> {
    role.owns(q.shard)?;
    endpoint.reopened(
        ShardId(q.shard), q.epoch, WriterEpoch(q.home_epoch), Version(q.after), codec::committed_all_from(&q.landed)?,
        codec::versions_from(&q.owed),
    ).await?;
    Ok(pb::Done::default())
}

async fn census_fence(endpoint: Arc<HomeEndpoint>) -> Result<pb::CensusFenceReply> {
    Ok(pb::CensusFenceReply { fence: endpoint.census_fence().await?.map(|fence| fence.0), error: None })
}

async fn pushed(endpoint: Arc<HomeEndpoint>) -> Result<pb::PushedReply> {
    Ok(pb::PushedReply { count: endpoint.pushed().await?, error: None })
}

async fn pushed_after(endpoint: Arc<HomeEndpoint>, q: pb::PushedAfterRequest) -> Result<pb::PushedReply> {
    Ok(pb::PushedReply { count: endpoint.pushed_after(q.seen).await?, error: None })
}

async fn registered(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::ShardRequest) -> Result<pb::Done> {
    role.owns(q.shard)?;
    endpoint.registered(ShardId(q.shard), q.received_through.map(Version)).await?;
    Ok(pb::Done::default())
}

async fn undecided_grants(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::UndecidedGrantsRequest) -> Result<pb::Done> {
    role.owns(q.coordinator)?;
    let (coordinator, grants) = codec::undecided_grants_from(&q)?;
    endpoint.undecided_grants(coordinator, grants).await?;
    Ok(pb::Done::default())
}

async fn publish_shard_root(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::PublishShardRootRequest) -> Result<pb::PublishShardRootReply> {
    role.owns(q.shard)?;
    let root = codec::shard_root_from(q.root.as_ref().ok_or_else(|| malformed("shard root"))?)?;
    let listed = endpoint.publish_shard_root(ShardId(q.shard), q.epoch, root).await?;
    Ok(pb::PublishShardRootReply { listed, error: None })
}

async fn staging_work(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::StagingWorkRequest) -> Result<pb::StagingWorkReply> {
    role.owns(q.shard)?;
    let work = endpoint.staging_work(ShardId(q.shard), q.epoch).await?;
    Ok(pb::StagingWorkReply { edits: codec::staging_edits(&work)?, error: None })
}

async fn staging_done(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::StagingDoneRequest) -> Result<pb::Done> {
    role.owns(q.shard)?;
    endpoint.staging_done(ShardId(q.shard), q.epoch, codec::staging_ids_from(&q.ids)?).await?;
    Ok(pb::Done::default())
}

async fn flush_work(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::FlushWorkRequest) -> Result<pb::FlushWorkReply> {
    role.owns(q.shard)?;
    let work = endpoint.flush_work(ShardId(q.shard), q.epoch, q.root_through.map(logkeeper_contract::Lsn)).await?;
    Ok(pb::FlushWorkReply {
        through: work.through.map(|through| through.0),
        first_open_fold: work.first_open_fold.map(|v| v.0),
        error: None,
    })
}

async fn floor_work(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::FloorWorkRequest) -> Result<pb::FloorWorkReply> {
    role.owns(q.shard)?;
    let floors = endpoint.floor_work(ShardId(q.shard), q.epoch).await?;
    codec::named_floors(&floors)
}

async fn floor_done(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::FloorDoneRequest) -> Result<pb::Done> {
    role.owns(q.shard)?;
    endpoint.floor_done(ShardId(q.shard), q.epoch, Version(q.through)).await?;
    Ok(pb::Done::default())
}

/// R79 §3.2: a shard writer registers only its own shard's segment.
async fn register_segment(endpoint: Arc<HomeEndpoint>, role: CallerRole, q: pb::RegisterSegmentRequest) -> Result<pb::Done> {
    role.owns(q.shard)?;
    let registration = rtdb_history::mark_fold::SegmentEntry {
        shard: q.shard, epoch: q.epoch, base_lsn: q.base_lsn,
        segment: q.segment.as_slice().try_into().map_err(|_| malformed("a 16-byte segment id"))?,
        genesis_digest: q.genesis_digest.as_slice().try_into().map_err(|_| malformed("a 32-byte genesis digest"))?,
    };
    endpoint.register_segment(registration, q.seat).await?;
    Ok(pb::Done::default())
}

#[derive(Clone, Copy)]
enum RequestFields {
    Current,
    CheckGrantAsk,
}

struct ShardCodec<Reply, Request> {
    prost: ProstCodec<Reply, Request>,
    fields: RequestFields,
}

impl<Reply: Message + Send + 'static, Request: Message + Default + Send + 'static> Codec for ShardCodec<Reply, Request> {
    type Encode = Reply;
    type Decode = Result<Request>;
    type Encoder = ProstEncoder<Reply>;
    type Decoder = ShardRequestDecoder<Request>;

    fn encoder(&mut self) -> Self::Encoder { self.prost.encoder() }

    fn decoder(&mut self) -> Self::Decoder {
        ShardRequestDecoder { prost: self.prost.decoder(), fields: self.fields }
    }
}

struct ShardRequestDecoder<Request> {
    prost: ProstDecoder<Request>,
    fields: RequestFields,
}

impl<Request: Message + Default + Send + 'static> Decoder for ShardRequestDecoder<Request> {
    type Item = Result<Request>;
    type Error = Status;

    fn decode(&mut self, frame: &mut DecodeBuf<'_>) -> std::result::Result<Option<Self::Item>, Status> {
        match self.fields {
            RequestFields::Current => self.prost.decode(frame).map(|request| request.map(Ok)),
            RequestFields::CheckGrantAsk => {
                let frame = frame.copy_to_bytes(frame.remaining());
                codec::decode_grant_request(&frame).map(Some)
            }
        }
    }
}

/// One unary call: `handle` answers the decoded request, and its refusal becomes the reply's error.
fn unary<E, Q, R, Fut>(
    endpoint: E, request: http::Request<Body>, handle: impl FnOnce(E, Q) -> Fut + Send + 'static,
) -> BoxFuture<std::result::Result<http::Response<Body>, Infallible>>
where
    E: Send + 'static,
    Q: prost::Message + Default + Send + Sync + 'static,
    R: Wire,
    Fut: Future<Output = Result<R>> + Send + 'static,
{
    struct Method<E, Q, R, H>(Option<(E, H)>, PhantomData<fn(Q) -> R>);

    impl<E, Q, R, H, Fut> UnaryService<Result<Q>> for Method<E, Q, R, H>
    where
        E: Send + 'static,
        Q: prost::Message + Default + Send + Sync + 'static,
        R: Wire,
        H: FnOnce(E, Q) -> Fut + Send + 'static,
        Fut: Future<Output = Result<R>> + Send + 'static,
    {
        type Response = R;
        type Future = BoxFuture<std::result::Result<Response<R>, Status>>;

        fn call(&mut self, request: Request<Result<Q>>) -> Self::Future {
            let taken = self.0.take();
            Box::pin(async move {
                let Some((endpoint, handle)) = taken else { return Err(Status::internal("A unary call runs once")) };
                let result = match request.into_inner() {
                    Ok(request) => handle(endpoint, request).await,
                    Err(error) => Err(error),
                };
                let reply = match result {
                    Ok(reply) => reply,
                    Err(error) => R::refused(encode_anomaly(&error)),
                };
                Ok(Response::new(reply))
            })
        }
    }

    let fields = match request.uri().path() {
        paths::GRANT | paths::GRANT_BATCH => RequestFields::CheckGrantAsk,
        _ => RequestFields::Current,
    };
    Box::pin(async move {
        let method = Method(Some((endpoint, handle)), PhantomData);
        let mut grpc = Grpc::new(ShardCodec { prost: ProstCodec::default(), fields })
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES);
        Ok(grpc.unary(method, request).await)
    })
}

impl Service<http::Request<Body>> for ShardService {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<std::result::Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> { Poll::Ready(Ok(())) }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let (endpoint, role) = (Arc::clone(&self.endpoint), self.role);
        let path = request.uri().path().to_owned();
        if !role.allows(&path) {
            return Box::pin(async { Ok(Status::permission_denied("This peer may not make this shard call").into_http()) });
        }
        macro_rules! call {
            ($handler:ident, role) => { unary(endpoint, request, move |endpoint, q| $handler(endpoint, role, q)) };
            ($handler:ident) => { unary(endpoint, request, move |endpoint, q| $handler(endpoint, q)) };
        }
        match path.as_str() {
            paths::GRANT => call!(grant, role),
            paths::GRANT_BATCH => call!(grant_batch, role),
            paths::SUBMIT_BATCH => call!(submit_batch, role),
            paths::GRANT_XACT => call!(grant_xact, role),
            paths::ASK_ERASE_TURN => call!(ask_erase_turn, role),
            paths::AWAIT_ERASE_TURN => call!(await_erase_turn, role),
            paths::WITHDRAW_ERASE_TURN => call!(withdraw_erase_turn, role),
            paths::XACT_READY => call!(xact_ready),
            paths::XACT_END => call!(xact_end),
            paths::FORWARDED => call!(forwarded),
            paths::STREAM_ROUND => call!(stream_round),
            paths::COMPLETENESS => call!(completeness),
            paths::MARK => call!(mark),
            paths::REGISTER => call!(register),
            paths::ATTACH => call!(attach, role),
            paths::HOME_EPOCH => unary(endpoint, request, move |endpoint, _: pb::Empty| home_epoch(endpoint)),
            paths::ACK_HOLDS => call!(ack_holds, role),
            paths::OWED => call!(owed, role),
            paths::MAIL => call!(mail, role),
            paths::ADMIT => call!(admit, role),
            paths::LANDED => call!(landed, role),
            paths::REFUSED => call!(refused, role),
            paths::RELEASE => call!(release, role),
            paths::LOST => call!(lost, role),
            paths::REMAIL => call!(remail, role),
            paths::LOST_MAIL => call!(lost_mail, role),
            paths::RESOLVE_LOST => call!(resolve_lost, role),
            paths::REOPENED => call!(reopened, role),
            paths::CENSUS_FENCE => unary(endpoint, request, move |endpoint, _: pb::Empty| census_fence(endpoint)),
            paths::PUSHED => unary(endpoint, request, move |endpoint, _: pb::Empty| pushed(endpoint)),
            paths::PUSHED_AFTER => call!(pushed_after),
            paths::REGISTERED => call!(registered, role),
            paths::UNDECIDED_GRANTS => call!(undecided_grants, role),
            paths::PUBLISH_SHARD_ROOT => call!(publish_shard_root, role),
            paths::HANDOFF_TRIM => call!(handoff_trim, role),
            paths::TAKE_READ_LEASE => call!(take_read_lease),
            paths::RENEW_READ_LEASE => call!(renew_read_lease),
            paths::RELEASE_READ_LEASE => call!(release_read_lease),
            paths::READ_FLOOR => call!(read_floor, role),
            paths::BEGIN_TRIM => call!(begin_trim, role),
            paths::CUT_TIME => call!(cut_time),
            paths::CUSTODY_FIRING => call!(custody_firing),
            paths::CERTIFY_CUT => unary(endpoint, request, move |endpoint, _: pb::Empty| certify_cut(endpoint)),
            paths::RESERVE => call!(reserve),
            paths::CHECK_TURN => call!(check_turn),
            paths::END_TURN => call!(end_turn),
            paths::STAGING_WORK => call!(staging_work, role),
            paths::STAGING_DONE => call!(staging_done, role),
            paths::FLUSH_WORK => call!(flush_work, role),
            paths::FLOOR_WORK => call!(floor_work, role),
            paths::FLOOR_DONE => call!(floor_done, role),
            paths::REGISTER_SEGMENT => call!(register_segment, role),
            _ => Box::pin(async { Ok(Status::unimplemented("Unknown shard peer call").into_http()) }),
        }
    }
}
