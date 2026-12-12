//! The client of `rtdb.shard.v1.ShardPort`: [`GrpcHome`], a [`HomeSide`] over a channel of [`Dial`]ed connections.
//!
//! A call whose reply is lost, or whose connection the transport could not make, answers [`peer_lost`]: it may or may not
//! have run. [`remote_home`] puts [`Resending`] over it, which repeats the call with its key. Home's refusals arrive in
//! the reply and keep their codes.

use std::{
    collections::BTreeSet,
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::{Version, WriterEpoch}, error::{Anomaly, Result}, timestamp::Timestamp};
use rtdb_wire::{error_codec::decode_anomaly, shard::v1 as pb};
use rtdb_shard::{
    AskEraseTurn, AwaitEraseTurn, EraseGrant, EraseTurnAnswer, EraseXactAsk,
    BatchGranted, CallKey, CommittedFrame, Forwarded, FrameBatch, GrantAsk, Granted, HomeLog, HomeSide, Owing, ReadLeaseGrant, Registration, Resending,
    Report, ReserveAsk, ShardRoot, StagingWork, SubmitAnswer, StreamRound, TurnCheckAsk, XactAsk, XactEnd, peer_lost,
    reservation::{Check, Grant, Ticket},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tonic::{Code, Request, Status, transport::{Channel, Endpoint, server::Connected}};
use tonic_prost::ProstCodec;
use uuid::Uuid;

use crate::{
    codec,
    errors::{FORBIDDEN, MALFORMED, UNKNOWN_CALL},
    paths,
    wire::Wire,
};

/// Any byte stream a connection can run over.
pub trait Duplex: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Duplex for T {}

/// One connection, as tonic's transport takes it.
pub struct Link(Box<dyn Duplex>);

impl Link {
    pub fn new(stream: Box<dyn Duplex>) -> Self { Self(stream) }
}

impl Connected for Link {
    type ConnectInfo = ();
    fn connect_info(&self) {}
}

impl AsyncRead for Link {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for Link {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> { Pin::new(&mut *self.0).poll_flush(cx) }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> { Pin::new(&mut *self.0).poll_shutdown(cx) }
}

/// Opens a connection to home: over the peer channel in production, a duplex pipe in a test. Called again whenever the
/// channel lost its connection.
#[async_trait::async_trait]
pub trait Dial: Send + Sync {
    async fn dial(&self) -> io::Result<Box<dyn Duplex>>;
}

/// [`HomeSide`] over gRPC. It makes each call once; behind [`Resending`] ([`remote_home`]) it repeats a lost one.
pub struct GrpcHome {
    channel: Channel,
}

fn lost(status: &Status) -> Anomaly {
    match status.code() {
        Code::PermissionDenied => Anomaly::from_code(FORBIDDEN, status.message().to_owned()),
        Code::Unimplemented => Anomaly::from_code(UNKNOWN_CALL, status.message().to_owned()),
        _ => peer_lost(format!("A shard peer call was lost: {status}")),
    }
}

impl GrpcHome {
    /// A client whose connections `dial` opens, lazily and again after one drops.
    pub fn new(dial: Arc<dyn Dial>) -> Self {
        let connector = tower::service_fn(move |_: http::Uri| {
            let dial = Arc::clone(&dial);
            async move { dial.dial().await.map(|stream| hyper_util::rt::TokioIo::new(Link::new(stream))) }
        });
        let channel = Endpoint::from_static("http://home.shard.rtdb").connect_with_connector_lazy(connector);
        Self { channel }
    }

    async fn call<Q, R>(&self, path: &'static str, request: Q) -> Result<R>
    where
        Q: prost::Message + Send + Sync + 'static,
        R: Wire,
    {
        let mut grpc = tonic::client::Grpc::new(self.channel.clone())
            .max_decoding_message_size(crate::service::MAX_MESSAGE_BYTES)
            .max_encoding_message_size(crate::service::MAX_MESSAGE_BYTES);
        grpc.ready().await.map_err(|error| peer_lost(format!("A shard peer connection is not ready: {error}")))?;
        let reply = grpc
            .unary(Request::new(request), http::uri::PathAndQuery::from_static(path), ProstCodec::<Q, R>::default())
            .await
            .map_err(|status| lost(&status))?
            .into_inner();
        match reply.error() {
            Some(error) => Err(decode_anomaly(error)),
            None => Ok(reply),
        }
    }
}

/// A home across the network for an own-log port: calls repeated while their reply is lost, `attempts` times at most.
pub fn remote_home(dial: Arc<dyn Dial>, attempts: usize) -> Arc<dyn HomeSide> {
    Arc::new(Resending::new(GrpcHome::new(dial), attempts))
}

fn call_of(key: CallKey) -> Option<pb::Call> { Some(pb::Call { id: key.id, after: key.after }) }

fn granted_of(reply: &pb::GrantReply) -> Result<Option<Granted>> { reply.granted.as_ref().map(codec::granted_from).transpose() }

#[async_trait::async_trait]
impl HomeSide for GrpcHome {
    async fn grant(&self, key: CallKey, ask: GrantAsk) -> Result<Option<Granted>> {
        let reply: pb::GrantReply = self.call(paths::GRANT, pb::GrantRequest { key: call_of(key), ask: Some(codec::grant_ask(&ask)) }).await?;
        granted_of(&reply)
    }

    async fn grant_batch(&self, key: CallKey, ask: GrantAsk, reports: Vec<Report>) -> Result<BatchGranted> {
        let reply: pb::GrantBatchReply = self.call(
            paths::GRANT_BATCH,
            pb::GrantBatchRequest { key: call_of(key), ask: Some(codec::grant_ask(&ask)), reports: codec::reports(&reports)? },
        ).await?;
        codec::batch_granted_from(&reply)
    }

    async fn submit_batch(&self, batch: FrameBatch, reports: Vec<Report>) -> Result<SubmitAnswer> {
        let reply: pb::SubmitBatchReply = self.call(
            paths::SUBMIT_BATCH, pb::SubmitBatchRequest { batch: Some(codec::batch(&batch)?), reports: codec::reports(&reports)? },
        ).await?;
        codec::submit_answer_from(&reply)
    }

    async fn grant_xact(&self, key: CallKey, ask: XactAsk) -> Result<Option<Granted>> {
        let reply: pb::GrantReply =
            self.call(paths::GRANT_XACT, pb::XactGrantRequest { key: call_of(key), ask: Some(codec::xact_ask(&ask)) }).await?;
        granted_of(&reply)
    }

    async fn grant_erase_xact(&self, key: CallKey, ask: EraseXactAsk) -> Result<Option<EraseGrant>> {
        let reply: pb::GrantReply = self.call(paths::GRANT_XACT, pb::XactGrantRequest {
            key: call_of(key), ask: Some(codec::erase_xact_ask(&ask)),
        }).await?;
        codec::erase_grant_from(reply)
    }

    async fn ask_erase_turn(&self, key: CallKey, ask: AskEraseTurn) -> Result<EraseTurnAnswer> {
        let reply: pb::EraseTurnReply = self.call(paths::ASK_ERASE_TURN, codec::ask_erase_turn(call_of(key), ask)).await?;
        codec::erase_turn_answer_from(reply)
    }

    async fn await_erase_turn(&self, ask: AwaitEraseTurn) -> Result<EraseTurnAnswer> {
        let reply: pb::EraseTurnReply = self.call(paths::AWAIT_ERASE_TURN, codec::await_erase_turn(ask)).await?;
        codec::erase_turn_answer_from(reply)
    }

    async fn withdraw_erase_turn(&self, ask: AwaitEraseTurn) -> Result<()> {
        let _: pb::Done = self.call(paths::WITHDRAW_ERASE_TURN, codec::await_erase_turn(ask)).await?;
        Ok(())
    }

    async fn xact_ready(&self, v: Version) -> Result<()> {
        let _: pb::Done = self.call(paths::XACT_READY, pb::VersionRequest { v: v.0 }).await?;
        Ok(())
    }

    async fn xact_end(&self, v: Version) -> Result<XactEnd> {
        let reply: pb::XactEndReply = self.call(paths::XACT_END, pb::VersionRequest { v: v.0 }).await?;
        codec::end_from(&reply)
    }

    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        let reply: pb::ForwardedReply = self.call(
            paths::FORWARDED, pb::ForwardedRequest { shard: shard.0, after: after.0, globals_after: globals_after.0 },
        ).await?;
        codec::forwarded_from(&reply)
    }

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        let reply: pb::StreamRoundReply = self.call(
            paths::STREAM_ROUND, pb::StreamRoundRequest { shard: shard.0, epoch, home_epoch: home_epoch.0 },
        ).await?;
        Ok(StreamRound { head: reply.head.map(Version) })
    }

    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> {
        let reply: pb::CompletenessReply =
            self.call(paths::COMPLETENESS, pb::CompletenessRequest { shard: shard.0, through: through.0 }).await?;
        Ok(reply.complete)
    }

    async fn mark(&self, through: Version, principal: Option<[u8; 32]>) -> Result<Version> {
        let reply: pb::MarkReply = self.call(paths::MARK, pb::MarkRequest { through: through.0, principal: principal.map(|digest| digest.to_vec()) }).await?;
        Ok(Version(reply.w))
    }

    async fn register(&self, held: Option<u64>) -> Result<Registration> {
        let reply: pb::RegisterReply = self.call(paths::REGISTER, pb::RegisterRequest { held }).await?;
        Ok(codec::registration_from(&reply))
    }

    async fn attach(&self, shard: ShardId, database: Uuid, _log: Arc<dyn HomeLog>) -> Result<()> {
        let _: pb::Done = self.call(paths::ATTACH, pb::AttachRequest { shard: shard.0, database: database.as_bytes().to_vec() }).await?;
        Ok(())
    }

    async fn home_epoch(&self) -> Result<WriterEpoch> {
        let reply: pb::HomeEpochReply = self.call(paths::HOME_EPOCH, pb::Empty {}).await?;
        Ok(WriterEpoch(reply.epoch))
    }

    async fn ack_holds(&self, shard: ShardId) -> Result<bool> {
        let reply: pb::AckHoldsReply = self.call(paths::ACK_HOLDS, pb::ShardRequest { shard: shard.0, received_through: None }).await?;
        Ok(reply.acked)
    }

    async fn handoff_trim_blocked(&self, shard: ShardId) -> Result<bool> {
        let reply: pb::HandoffTrimReply = self.call(paths::HANDOFF_TRIM, pb::ShardRequest { shard: shard.0, received_through: None }).await?;
        Ok(reply.blocked)
    }

    async fn begin_trim(&self, shard: ShardId, epoch: u64, frontier: Version) -> Result<()> {
        let _: pb::Done = self.call(paths::BEGIN_TRIM, pb::BeginTrimRequest { shard: shard.0, epoch, frontier: frontier.0 }).await?;
        Ok(())
    }

    async fn read_floor(&self, shard: ShardId) -> Result<Option<Version>> {
        let reply: pb::ReadFloorReply = self.call(paths::READ_FLOOR, pb::ShardRequest { shard: shard.0, received_through: None }).await?;
        Ok(reply.held.then_some(Version(reply.floor)))
    }

    async fn take_read_lease(&self, shards: BTreeSet<ShardId>, at: Version) -> Result<ReadLeaseGrant> {
        let request = pb::TakeReadLeaseRequest { shards: shards.into_iter().map(|shard| shard.0).collect(), at: at.0 };
        let reply: pb::ReadLeaseReply = self.call(paths::TAKE_READ_LEASE, request).await?;
        Ok(codec::read_lease_from(&reply))
    }

    async fn renew_read_lease(&self, id: u64) -> Result<ReadLeaseGrant> {
        let reply: pb::ReadLeaseReply = self.call(paths::RENEW_READ_LEASE, pb::ReadLeaseIdRequest { id }).await?;
        Ok(codec::read_lease_from(&reply))
    }

    async fn release_read_lease(&self, id: u64) -> Result<()> {
        let _: pb::Done = self.call(paths::RELEASE_READ_LEASE, pb::ReadLeaseIdRequest { id }).await?;
        Ok(())
    }


    async fn cut_time(&self, cut: Version) -> Result<Option<Timestamp>> {
        let reply: pb::CutTimeReply = self.call(paths::CUT_TIME, pb::CutTimeRequest { at: cut.0 }).await?;
        Ok(reply.known.then_some(Timestamp(reply.time)))
    }

    async fn custody_firing(&self, custodian: Option<Uuid>, interest: Uuid, place: &[u8]) -> Result<Option<Uuid>> {
        let request = pb::CustodyFiringRequest {
            custodian: custodian.map(|custodian| custodian.as_bytes().to_vec()), interest: interest.as_bytes().to_vec(), place: place.to_vec(),
        };
        let reply: pb::CustodyFiringReply = self.call(paths::CUSTODY_FIRING, request).await?;
        if !reply.held {
            return Ok(None);
        }
        Uuid::from_slice(&reply.event).map(Some).map_err(|_| Anomaly::from_code(MALFORMED, "A custody firing names no valid event"))
    }

    async fn certify_cut(&self) -> Result<Version> {
        let reply: pb::CertifyCutReply = self.call(paths::CERTIFY_CUT, pb::Empty {}).await?;
        Ok(Version(reply.at))
    }

    async fn reserve(&self, ask: ReserveAsk) -> Result<Grant> {
        let reply: pb::ReserveReply = self.call(paths::RESERVE, codec::reserve_request(&ask)?).await?;
        codec::reserve_reply_from(&reply)
    }

    async fn check_turn(&self, ask: TurnCheckAsk<'_>) -> Result<Check> {
        let reply: pb::CheckTurnReply = self.call(paths::CHECK_TURN, codec::check_request(&ask)).await?;
        codec::check_from(&reply)
    }

    async fn finish_turn(&self, ticket: &Ticket) -> Result<()> {
        let _: pb::Done = self.call(paths::END_TURN, pb::EndTurnRequest { ticket: Some(codec::ticket(ticket)) }).await?;
        Ok(())
    }

    async fn owed(&self, shard: ShardId) -> Result<Owing> {
        let reply: pb::OwedReply = self.call(paths::OWED, pb::ShardRequest { shard: shard.0, received_through: None }).await?;
        Ok(codec::owed_from(&reply))
    }

    async fn mail(&self, shard: ShardId) -> Result<Vec<FrameBatch>> {
        let reply: pb::MailReply = self.call(paths::MAIL, pb::ShardRequest { shard: shard.0, received_through: None }).await?;
        codec::batches_from(&reply.batches)
    }

    async fn admit(&self, batch: &FrameBatch, on_behalf: bool) -> Result<()> {
        let _: pb::Done = self.call(paths::ADMIT, pb::AdmitRequest { batch: Some(codec::batch(batch)?), on_behalf }).await?;
        Ok(())
    }

    async fn landed(&self, shard: ShardId, frames: Vec<CommittedFrame>, released: Vec<Version>) -> Result<()> {
        let _: pb::Done = self.call(
            paths::LANDED,
            pb::LandedRequest { shard: shard.0, frames: codec::committed_all(&frames)?, released: codec::versions(&released) },
        ).await?;
        Ok(())
    }

    async fn refused(&self, batch: FrameBatch) -> Result<()> {
        let _: pb::Done = self.call(paths::REFUSED, pb::RefusedRequest { batch: Some(codec::batch(&batch)?) }).await?;
        Ok(())
    }

    async fn release(&self, shard: ShardId, versions: Vec<Version>) -> Result<()> {
        let _: pb::Done = self.call(paths::RELEASE, pb::VersionsRequest { shard: shard.0, versions: codec::versions(&versions) }).await?;
        Ok(())
    }

    async fn lost(&self, shard: ShardId, versions: Vec<Version>) -> Result<()> {
        let _: pb::Done = self.call(paths::LOST, pb::VersionsRequest { shard: shard.0, versions: codec::versions(&versions) }).await?;
        Ok(())
    }

    async fn remail(&self, shard: ShardId, batches: Vec<FrameBatch>) -> Result<()> {
        let _: pb::Done = self.call(paths::REMAIL, pb::BatchesRequest { shard: shard.0, batches: codec::batches(&batches)? }).await?;
        Ok(())
    }

    async fn lost_mail(&self, shard: ShardId, batches: Vec<FrameBatch>) -> Result<()> {
        let _: pb::Done = self.call(paths::LOST_MAIL, pb::BatchesRequest { shard: shard.0, batches: codec::batches(&batches)? }).await?;
        Ok(())
    }

    async fn resolve_lost(&self, shard: ShardId, read: Vec<CommittedFrame>, reported_above: Option<Version>) -> Result<()> {
        let _: pb::Done = self.call(
            paths::RESOLVE_LOST,
            pb::ResolveLostRequest { shard: shard.0, read: codec::committed_all(&read)?, reported_above: reported_above.map(|v| v.0) },
        ).await?;
        Ok(())
    }

    async fn reopened(
        &self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, landed: Vec<CommittedFrame>, owed: Vec<Version>,
    ) -> Result<()> {
        let _: pb::Done = self.call(
            paths::REOPENED,
            pb::ReopenedRequest {
                shard: shard.0, epoch, home_epoch: home_epoch.0, after: after.0, landed: codec::committed_all(&landed)?,
                owed: codec::versions(&owed),
            },
        ).await?;
        Ok(())
    }

    async fn census_fence(&self) -> Result<Option<Timestamp>> {
        let reply: pb::CensusFenceReply = self.call(paths::CENSUS_FENCE, pb::Empty {}).await?;
        Ok(reply.fence.map(Timestamp))
    }

    async fn pushed(&self) -> Result<u64> {
        let reply: pb::PushedReply = self.call(paths::PUSHED, pb::Empty {}).await?;
        Ok(reply.count)
    }

    async fn pushed_after(&self, seen: u64) -> Result<u64> {
        let reply: pb::PushedReply = self.call(paths::PUSHED_AFTER, pb::PushedAfterRequest { seen }).await?;
        Ok(reply.count)
    }

    async fn registered(&self, shard: ShardId, received_through: Option<Version>) -> Result<()> {
        let _: pb::Done = self.call(paths::REGISTERED, pb::ShardRequest { shard: shard.0, received_through: received_through.map(|v| v.0) }).await?;
        Ok(())
    }

    async fn undecided_grants(&self, coordinator: ShardId, grants: Vec<rtdb_shard::UndecidedGrant>) -> Result<()> {
        let _: pb::Done = self.call(paths::UNDECIDED_GRANTS, codec::undecided_grants_to(coordinator, &grants)).await?;
        Ok(())
    }

    async fn publish_shard_root(&self, shard: ShardId, epoch: u64, root: ShardRoot) -> Result<bool> {
        let reply: pb::PublishShardRootReply = self.call(
            paths::PUBLISH_SHARD_ROOT, pb::PublishShardRootRequest { shard: shard.0, epoch, root: Some(codec::shard_root(&root)) },
        ).await?;
        Ok(reply.listed)
    }

    async fn staging_work(&self, shard: ShardId, epoch: u64) -> Result<Vec<StagingWork>> {
        let reply: pb::StagingWorkReply = self.call(paths::STAGING_WORK, pb::StagingWorkRequest { shard: shard.0, epoch }).await?;
        codec::staging_edits_from(&reply.edits)
    }

    async fn staging_done(&self, shard: ShardId, epoch: u64, ids: Vec<rtdb_value::hash::Digest>) -> Result<()> {
        let _: pb::Done = self.call(paths::STAGING_DONE, pb::StagingDoneRequest { shard: shard.0, epoch, ids: codec::staging_ids(&ids) }).await?;
        Ok(())
    }

    async fn flush_work(&self, shard: ShardId, epoch: u64, root_through: Option<logkeeper_contract::Lsn>) -> Result<rtdb_shard::FlushWork> {
        let reply: pb::FlushWorkReply = self.call(paths::FLUSH_WORK, pb::FlushWorkRequest {
            shard: shard.0, epoch, root_through: root_through.map(|through| through.0),
        }).await?;
        Ok(rtdb_shard::FlushWork {
            through: reply.through.map(Version),
            first_open_fold: reply.first_open_fold.map(Version),
        })
    }

    async fn floor_work(&self, shard: ShardId, epoch: u64) -> Result<rtdb_writer::plane::NamedFloors> {
        let reply: pb::FloorWorkReply = self.call(paths::FLOOR_WORK, pb::FloorWorkRequest { shard: shard.0, epoch }).await?;
        codec::named_floors_from(&reply)
    }

    async fn floor_done(&self, shard: ShardId, epoch: u64, through: Version) -> Result<()> {
        let _: pb::Done = self.call(paths::FLOOR_DONE, pb::FloorDoneRequest { shard: shard.0, epoch, through: through.0 }).await?;
        Ok(())
    }

    async fn register_segment(&self, registration: rtdb_history::mark_fold::SegmentEntry, seat: Option<String>) -> Result<()> {
        let _: pb::Done = self.call(paths::REGISTER_SEGMENT, pb::RegisterSegmentRequest {
            shard: registration.shard, epoch: registration.epoch, segment: registration.segment.to_vec(),
            genesis_digest: registration.genesis_digest.to_vec(), base_lsn: registration.base_lsn, seat,
        }).await?;
        Ok(())
    }
}
