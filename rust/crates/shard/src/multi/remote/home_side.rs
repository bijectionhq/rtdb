//! Home as a shard's port sees it, and the calls that cross the network when the shard writes on another machine
//! (SHARD-v2 §0 R4, §3, §4, §7).
//!
//! # What crosses, what stays local
//!
//! A shard other than home appends its frames to its own Logkeeper database ([`crate::OwnLogPort`]); that append, the
//! shard's replay and its flush stay in the shard's process. Everything an own-log port asks of home is [`HomeSide`]:
//!
//! | call | SHARD-v2 | idempotency |
//! |---|---|---|
//! | `grant`, `grant_xact` | grants per batch, X1 hold | keyed by [`CallKey`]; [`HomeEndpoint`] answers a repeated key from its memo |
//! | `ack_holds` | X1 hold-ack | a hold acknowledged twice is acknowledged once |
//! | `handoff_trim_blocked` | R60 F1, a receiver whose checkpoint does not cover its `Adopted` | a read |
//! | `owed`, `mail`, `landed`, `refused`, `remail`, `lost_mail` | X3/X4/X6 decision delivery: the copies home owes | a mail batch is pending at the endpoint until a report settles it; a repeated report finds it settled |
//! | `admit`, `release`, `lost`, `landed` (own frames), `reopened`, `resolve_lost` | frame admission, V1, V9 | keyed by version; home's handlers are idempotent |
//! | `xact_ready`, `xact_end` | X2 durable-prefix answer, X7 end | level-triggered reads of home's ledger |
//! | `forwarded`, `stream_round`, `completeness` | V5, §4 reads | reads |
//! | `mark`, `register` | §3 on-demand Mark, lease registration | a Mark is keyed by its `w`; a registration is a TTL lease, so a lost reply leaks one that expires |
//! | `take_read_lease`, `renew_read_lease`, `release_read_lease`, `read_floor` | ix-interface 2, A21: a pinned cut's retention on an owner its reader cannot pin in memory | a lease is a TTL lease with a maximum, so a lost reply leaks one that expires; a renewal and a release name its id; `read_floor` is a read |
//! | `publish_shard_root` | R4 root publication: a seated shard's flushed root reaches home's root of roots | keyed by the root, monotone; only at the current seat epoch |
//! | `scope_work`, `scope_done` | R56 scope mail: the scoped-erase jobs a due fired at home for an owner seated here, pulled, run on the seat's writer and answered with what each did | a job is named by its due: posting twice is one post, a job run again after a lost reply or a crash finds its work done at the owner, an answer repeated replaces the report held |
//! | `flush_work` | R60 S3 flush mail: the version a seat's durable root must cover for a restore, a fork, a declared loss or the age-bounded flush, pulled, and answered by `publish_shard_root` | one due per shard, the highest posted: a pull repeated after a lost reply is the same answer, and a flush repeated publishes a root at least as new |
//! | `staging_work`, `staging_done` | R37 staging mail: the staging-root edits home built on its own ground for an owner seated here, pulled and acknowledged after the seat appended them to its own stream | an edit is named by its digest: posting twice is one post, a delivery repeated after a lost reply or a crash before the acknowledgement lands once, an acknowledgement of a settled edit finds nothing |
//! | `floor_work`, `floor_done` | R76 floor mail: the whole set of the database's live named history holds, which an owner seated here keeps in its own stream and acknowledges by the set's stamp | the whole set is handed every time, never a delta: a delivery repeated after a lost reply or a crash lands nothing, and an older stamp acknowledged changes nothing |
//! | `reserve`, `check_turn`, `finish_turn` | R40: home's durable reservation book: a turn reserved (once: a repeat would issue a second), the earlier live turns a decision yields to with their footprints, a settled attempt's turn ended | `reserve` is made once and a lost reply leaves the turn to lapse; `check_turn` lapses what passed and answers the same on a repeat; `finish_turn` is idempotent. The decision's rows never cross: its owner judges its candidate against the rivals ([`HomeSide::order_turn`]) |
//! | `attach`, `registered`, `census_fence`, `home_epoch`, `pushed`, `pushed_after` | §7 beacon and registration of a home epoch, wake-ups | reads, set-inserts and monotone raises |
//!
//! A participant's read at `v - 1` (X2) is not a call to home: the coordinator reads the participant through its
//! database and the object store, as a follower does, and asks home only [`HomeSide::completeness`]. A shard writer
//! therefore listens on nothing: every call above goes from a shard to home, and home's mail is pulled, which is what
//! makes every call safe under a lost reply.
//!
//! A transport that loses a reply answers [`peer_lost`]. [`Resending`] repeats the call with the same key until it
//! answers or its attempts end; no decision reads how long that took. Home's own refusals ([`crate::SHARD_STALE`] and
//! the rest) travel in-band and are never repeated.

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use rtdb_fold_persisted::catalog::ShardRoot;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::{Version, WriterEpoch}, error::{Anomaly, Kind, Result, UnavailableKind}, timestamp::Timestamp};
use tokio::sync::OnceCell;
use uuid::Uuid;

use crate::OwnerPort;
use crate::multi::home::{Home, StagingWork};
use crate::JobsReport;
use rtdb_writer::due::ScopeJobDue;
use crate::owner::home::log::HomeLog;
use crate::multi::own::own_log::ShardDatabases;
use crate::{
    AskEraseTurn, AwaitEraseTurn, EraseGrant, EraseTurnAnswer, EraseXactAsk, CommittedFrame, Forwarded, FrameBatch, GrantAsk, Granted, ReadLeaseGrant, Registration, ReserveAsk, ShardPort, StreamRound, TurnAsk,
    TurnCheckAsk, XactAsk,
};
use crate::multi::xacts::XactEnd;

/// The key of one call that is not idempotent by its content: a grant. A port numbers its calls; a retry repeats the
/// number, and `after` names the oldest call still in flight, below which the endpoint forgets its answers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CallKey {
    pub id: u64,
    pub after: u64,
}

/// What home owes one shard right now: a copy or hold to deliver, and the lowest lost append to resolve.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Owing {
    pub owes: bool,
    pub lost_floor: Option<Version>,
}

/// A notice for home that must reach it, in order, before a shard's port goes on: what landed, what was refused or
/// released, what was lost. Home's handlers are idempotent, so a notice sent twice, as a lost reply makes it, does no
/// harm; one not sent yet is sent first by the port's next call, or with its next grant ([`HomeSide::grant_batch`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Report {
    Landed { frames: Vec<CommittedFrame>, released: Vec<Version> },
    Refused(FrameBatch),
    Release(Vec<Version>),
    Lost(Vec<Version>),
    Remail(Vec<FrameBatch>),
    LostMail(Vec<FrameBatch>),
}

impl Report {
    /// Tells `home` of `shard`'s report, by the call that carries it alone.
    pub async fn send<H: HomeSide + ?Sized>(self, home: &H, shard: ShardId) -> Result<()> {
        match self {
            Self::Landed { frames, released } => home.landed(shard, frames, released).await,
            Self::Refused(batch) => home.refused(batch).await,
            Self::Release(versions) => home.release(shard, versions).await,
            Self::Lost(versions) => home.lost(shard, versions).await,
            Self::Remail(batches) => home.remail(shard, batches).await,
            Self::LostMail(batches) => home.lost_mail(shard, batches).await,
        }
    }
}

/// What one [`HomeSide::grant_batch`] answers: the grant, or what the port delivers first. At most one of `granted`,
/// `mail` and `lost_floor` is set; none means home owes nothing and granted nothing, and the port asks again.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BatchGranted {
    pub granted: Option<Granted>,
    /// The frames home owes the shard, in order, when it granted nothing for them.
    pub mail: Vec<FrameBatch>,
    /// The lowest lost append of the shard's own log, which the port resolves before it asks again.
    pub lost_floor: Option<Version>,
}

/// The one call per shard batch (SHARD-v2 R4, group commit d44b2468a1): `reports` are applied in order, the shard's holds
/// acknowledged, and then, unless home owes the shard something its port delivers first, the grant is made under `key`.
/// What each step does is idempotent, and the grant is memoed under its key, so a repeated call, as a lost reply makes
/// it, answers what the first did: `remembered` is the grant the endpoint already made for this key, which is answered
/// before anything else is looked at, so that mail owed since cannot orphan a grant whose reply was lost.
pub async fn grant_batch_over<H: HomeSide + ?Sized>(
    home: &H, key: CallKey, ask: GrantAsk, reports: Vec<Report>, remembered: Option<Granted>,
) -> Result<BatchGranted> {
    let shard = ask.shard;
    for report in reports {
        report.send(home, shard).await?;
    }
    home.ack_holds(shard).await?;
    if let Some(granted) = remembered {
        return Ok(BatchGranted { granted: Some(granted), ..BatchGranted::default() });
    }
    let owing = home.owed(shard).await?;
    if owing.lost_floor.is_some() {
        return Ok(BatchGranted { lost_floor: owing.lost_floor, ..BatchGranted::default() });
    }
    if owing.owes {
        let mail = home.mail(shard).await?;
        if !mail.is_empty() {
            return Ok(BatchGranted { mail, ..BatchGranted::default() });
        }
    }
    Ok(BatchGranted { granted: home.grant(key, ask).await?, ..BatchGranted::default() })
}

/// What one [`HomeSide::submit_batch`] answers: `mail` and `lost_floor` are what home owes the shard that its port
/// delivers or resolves before the batch lands, and then asks again; neither means the batch is admitted.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SubmitAnswer {
    pub mail: Vec<FrameBatch>,
    pub lost_floor: Option<Version>,
}

impl SubmitAnswer {
    /// Whether home admitted the batch.
    pub fn admitted(&self) -> bool { self.mail.is_empty() && self.lost_floor.is_none() }
}

/// The one call per submitted batch (SHARD-v2 R4): `reports` are applied in order, then home answers what it owes the
/// shard first (the lowest lost append, or the mail that lands below the batch), and otherwise admits the batch.
/// The owner checks the durable census fence before its append (R87 §2.1 M5a).
/// Every step is idempotent, so the call needs no key and a repeat
/// after a lost reply answers what the first did.
pub async fn submit_over<H: HomeSide + ?Sized>(home: &H, batch: FrameBatch, reports: Vec<Report>) -> Result<SubmitAnswer> {
    let shard = batch.shard;
    for report in reports {
        report.send(home, shard).await?;
    }
    let owing = home.owed(shard).await?;
    if owing.lost_floor.is_some() {
        return Ok(SubmitAnswer { lost_floor: owing.lost_floor, ..SubmitAnswer::default() });
    }
    // SHARD-v2 §7: a frame the old home granted lies below the new home's beacon, so what home owes lands first only for
    // a batch of this home's epoch.
    if owing.owes && batch.home_epoch >= home.home_epoch().await? {
        let mail = home.mail(shard).await?;
        if !mail.is_empty() {
            return Ok(SubmitAnswer { mail, ..SubmitAnswer::default() });
        }
    }
    home.admit(&batch, false).await?;
    Ok(SubmitAnswer::default())
}

/// The error of a call whose reply never arrived, or whose request was refused by the transport before home saw it. The
/// call may or may not have run; repeating it with its key is safe.
pub fn peer_lost(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::HOME_UNREACHABLE, message.into())
}

/// Whether `error` is a transport's lost call ([`peer_lost`]).
pub fn is_peer_lost(error: &Anomaly) -> bool { matches!(error.kind, Kind::Unavailable(UnavailableKind::PeerIo)) }

/// What an own-log port, and a follower on a pool node, ask of home. In process it is [`LocalHome`]; across a network,
/// a transport client behind [`Resending`], served by [`HomeEndpoint`].
#[async_trait::async_trait]
pub trait HomeSide: Send + Sync {
    /// A batch grant, or `None` when home first owes the shard something its port delivers and asks again.
    async fn grant(&self, key: CallKey, ask: GrantAsk) -> Result<Option<Granted>>;
    /// A shard batch's whole exchange with home in one call: `reports`, the hold acknowledgement, and the grant, answered
    /// with the mail home owes when it grants nothing ([`grant_batch_over`]). Keyed like [`HomeSide::grant`].
    async fn grant_batch(&self, key: CallKey, ask: GrantAsk, reports: Vec<Report>) -> Result<BatchGranted> {
        grant_batch_over(self, key, ask, reports, None).await
    }
    /// A shard batch's whole exchange with home before it appends, in one call: the queued `reports`, what home owes the
    /// shard first and the admission ([`submit_over`]). A refusal is the call's error, definite.
    async fn submit_batch(&self, batch: FrameBatch, reports: Vec<Report>) -> Result<SubmitAnswer> {
        submit_over(self, batch, reports).await
    }
    async fn grant_erase_xact(&self, key: CallKey, ask: EraseXactAsk) -> Result<Option<EraseGrant>>;
    async fn ask_erase_turn(&self, key: CallKey, ask: AskEraseTurn) -> Result<EraseTurnAnswer>;
    async fn await_erase_turn(&self, ask: AwaitEraseTurn) -> Result<EraseTurnAnswer>;
    async fn withdraw_erase_turn(&self, ask: AwaitEraseTurn) -> Result<()>;
    /// A cross-shard transaction's framed grant `(v, v + 1)` (X1).
    async fn grant_xact(&self, key: CallKey, ask: XactAsk) -> Result<Option<Granted>>;
    async fn xact_ready(&self, v: Version) -> Result<()>;
    async fn xact_end(&self, v: Version) -> Result<XactEnd>;
    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded>;
    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound>;
    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool>;
    async fn mark(&self, through: Version, principal: Option<[u8; 32]>) -> Result<Version>;
    async fn register(&self, held: Option<u64>) -> Result<Registration>;

    /// Tells home where `shard`'s own database lives, so it reads a coordinator's installed end and the stream after a
    /// failover from it (§6.6). `log` is the writer's seat, which only a home in the same process uses.
    async fn attach(&self, shard: ShardId, database: Uuid, log: Arc<dyn HomeLog>) -> Result<()>;
    async fn home_epoch(&self) -> Result<WriterEpoch>;
    /// Acknowledges every hold home sent `shard` (X1); whether any was new.
    async fn ack_holds(&self, shard: ShardId) -> Result<bool>;
    /// R60 F1 only: whether any receiver's published root still needs the giver's tail.
    async fn handoff_trim_blocked(&self, shard: ShardId) -> Result<bool>;
    /// The lowest version a live read lease holds on `shard` ([`Home::read_floor`]): a pinned cut whose reader cannot pin the shard
    /// in memory keeps the shard's own log from being trimmed while its lease lives. `None` where none is held. A home that does
    /// not answer is no answer: the seat trims nothing.
    async fn read_floor(&self, shard: ShardId) -> Result<Option<Version>>;
    /// Takes a read lease on `shards` at `at` ([`ShardPort::take_read_lease`]).
    async fn take_read_lease(&self, shards: BTreeSet<ShardId>, at: Version) -> Result<ReadLeaseGrant>;
    /// Renews the read lease `id` ([`ShardPort::renew_read_lease`]).
    async fn renew_read_lease(&self, id: u64) -> Result<ReadLeaseGrant>;
    /// Releases the read lease `id` ([`ShardPort::release_read_lease`]).
    async fn release_read_lease(&self, id: u64) -> Result<()>;
    /// Reserves the next turn of home's durable book ([`OwnerPort::reserve`], SHARD-v2 R40). Not idempotent: a transport makes the call
    /// once, and a reply it loses leaves the turn to lapse. A transport that carries no book refuses `SHARD_UNSUPPORTED`.
    async fn reserve(&self, ask: ReserveAsk) -> Result<rtdb_typed::reservation::Grant> {
        let _ = ask;
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This home's transport carries no reservation book"))
    }
    /// What home's book answers the decision `ask` names (SHARD-v2 R40): the attempt admitted at its own turn, and the earlier live turns
    /// it yields to, with the footprint each holds. The decision's rows never cross: its owner judges them against the rivals
    /// ([`HomeSide::order_turn`]). A read that also lapses the turns past `now`; a repeat answers the same. A transport that carries no book
    /// refuses `SHARD_UNSUPPORTED`.
    async fn check_turn(&self, ask: TurnCheckAsk<'_>) -> Result<rtdb_typed::reservation::Check> {
        let _ = ask;
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This home's transport carries no reservation book"))
    }
    /// Orders one decision that carries a reservation turn by home's book ([`OwnerPort::order_turn`], SHARD-v2 R40): what home's book
    /// answers ([`HomeSide::check_turn`]) judged against the decision's candidate by its owner, wherever home is.
    async fn order_turn(&self, ask: TurnAsk<'_>) -> Result<crate::TurnOrder> {
        let check = self.check_turn(ask.check()).await?;
        Ok(crate::TurnOrder { turn: check.turn, defer: check.defer(ask.changes, ask.delta) })
    }
    /// Ends a settled attempt's turn ([`OwnerPort::finish_turn`]).
    async fn finish_turn(&self, ticket: &rtdb_typed::reservation::Ticket) -> Result<()> {
        let _ = ticket;
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This home's transport carries no reservation book"))
    }
    /// The system time of the version line at `cut` ([`OwnerPort::cut_time`]).
    async fn cut_time(&self, cut: Version) -> Result<Option<Timestamp>>;
    /// The event of the pending firing the custody slot of the cursor of `interest` at `place` holds in `custodian` (home's own where
    /// `None`), read through home's seat of the pool ([`OwnerPort::custody_firing`], SHARD-v2 R73): how a port that reaches home and
    /// reads no pool learns which custody owner holds a cursor's firing. A transport that carries no custody read refuses
    /// `SHARD_UNSUPPORTED`, and the caller keeps the guard where it is (fails closed).
    async fn custody_firing(&self, custodian: Option<Uuid>, interest: Uuid, place: &[u8]) -> Result<Option<Uuid>> {
        let _ = (custodian, interest, place);
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This home's transport reads no reaction custody"))
    }
    /// A cut home certifies under its current tenure ([`ShardPort::certify_cut`]).
    async fn certify_cut(&self) -> Result<Version> {
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "This home certifies no cut"))
    }
    async fn owed(&self, shard: ShardId) -> Result<Owing>;
    /// The frames home owes `shard`, in order: every one not yet settled by a report below.
    async fn mail(&self, shard: ShardId) -> Result<Vec<FrameBatch>>;
    async fn admit(&self, batch: &FrameBatch, on_behalf: bool) -> Result<()>;
    async fn landed(&self, shard: ShardId, frames: Vec<CommittedFrame>, released: Vec<Version>) -> Result<()>;
    async fn refused(&self, batch: FrameBatch) -> Result<()>;
    async fn release(&self, shard: ShardId, versions: Vec<Version>) -> Result<()>;
    async fn lost(&self, shard: ShardId, versions: Vec<Version>) -> Result<()>;
    async fn remail(&self, shard: ShardId, batches: Vec<FrameBatch>) -> Result<()>;
    async fn lost_mail(&self, shard: ShardId, batches: Vec<FrameBatch>) -> Result<()>;
    async fn resolve_lost(&self, shard: ShardId, read: Vec<CommittedFrame>, reported_above: Option<Version>) -> Result<()>;
    async fn reopened(
        &self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, landed: Vec<CommittedFrame>, owed: Vec<Version>,
    ) -> Result<()>;
    /// The census read fence, which home also raises its commit times to.
    async fn census_fence(&self) -> Result<Option<Timestamp>>;
    /// The counter that moves whenever home has something new for its shards.
    async fn pushed(&self) -> Result<u64>;
    /// Waits until the counter differs from `seen`, and answers it.
    async fn pushed_after(&self, seen: u64) -> Result<u64>;
    /// Registers `shard` with this home's epoch (§7 step 4).
    async fn registered(&self, shard: ShardId) -> Result<()>;
    /// Publishes `root`, the newest root of `shard`'s own catalog, to home's root of roots (SHARD-v2 R4): accepted from the
    /// shard's writer at its current seat epoch `epoch` only, refused `stale` otherwise. Keyed by the root and monotone, so
    /// a repeat after a lost reply answers what the first did. Answers whether home's root of roots lists a root at least
    /// as new already.
    async fn publish_shard_root(&self, shard: ShardId, epoch: u64, root: ShardRoot) -> Result<bool>;
    /// The staging-root edits home owes `shard`'s seat under `epoch` (SHARD-v2 R37, R57 §7), in order: a Stage or an Abandon of a
    /// part at this owner, which home built on its own ground from the owner's durable head. Every edit not yet acknowledged is
    /// handed again, so a reply lost or a seat that crashed before it acknowledged is repeated, and the seat's append of an edit
    /// whose result its root already is lands nothing. A seat that does not hold the shard's epoch is refused `stale`.
    async fn staging_work(&self, shard: ShardId, epoch: u64) -> Result<Vec<StagingWork>>;
    /// Acknowledges the edits `ids` of [`HomeSide::staging_work`]: each was appended to the shard's own stream, or no longer
    /// applies to its root. An id already settled is settled again.
    async fn staging_done(&self, shard: ShardId, epoch: u64, ids: Vec<rtdb_value::hash::Digest>) -> Result<()>;
    /// The scoped-erase jobs home owes `shard`'s seat under `epoch` (SHARD-v2 §5.1 R56), in order: a freeze
    /// clear or a post-purge compaction a due fired at home for this owner. Every job not yet answered is handed again, so a reply
    /// lost or a seat that crashed before it answered runs it again, which finds its work done. A seat that does not hold the
    /// shard's epoch is refused `stale`.
    async fn scope_work(&self, shard: ShardId, epoch: u64) -> Result<Vec<ScopeJobDue>>;
    /// Answers the jobs of [`HomeSide::scope_work`], each with what its run on the shard's writer did. A job answered again replaces
    /// its earlier report.
    async fn scope_done(&self, shard: ShardId, epoch: u64, reports: Vec<(ScopeJobDue, JobsReport)>) -> Result<()>;
    /// The flush home owes `shard`'s seat under `epoch` (SHARD-v2 R60 S3): the version its durable root, published with
    /// [`HomeSide::publish_shard_root`], must cover; `None` where it owes none or home's root of roots lists a root that covers it.
    /// The publication is the answer. A seat that does not hold the shard's epoch is refused `stale`.
    async fn flush_work(&self, shard: ShardId, epoch: u64) -> Result<Option<Version>>;
    /// The whole set of the database's live named history holds home owes `shard`'s seat under `epoch` (R76), stamped with the version
    /// of home's line it holds through: the seat keeps it in its own stream and acknowledges the stamp. The whole set is handed every
    /// time, never a delta, so a reply lost or a seat that crashed before it acknowledged takes it again, which lands nothing. A seat
    /// that does not hold the shard's epoch is refused `stale`.
    async fn floor_work(&self, shard: ShardId, epoch: u64) -> Result<rtdb_writer::plane::NamedFloors>;
    /// Acknowledges that `shard`'s own stream holds the set of [`HomeSide::floor_work`] stamped `through`. An older stamp changes nothing.
    async fn floor_done(&self, shard: ShardId, epoch: u64, through: Version) -> Result<()>;
    /// R79 §3.2 (S2): registers the segment an owner's writer appends to, after the head CAS that installed it and before
    /// its first append there. Home appends the `OwnerSegment` only for the shard's current epoch and `seat`, the seat its
    /// `Place` recorded, and answers once it is durable; a stale epoch or a zombie seat is refused. Idempotent: the standing
    /// entry registered again changes nothing.
    async fn register_segment(&self, registration: rtdb_history::mark_fold::SegmentEntry, seat: Option<String>) -> Result<()>;
}

/// Home in the same process: every call is lossless and its key is ignored.
pub struct LocalHome(pub Arc<Home>);

fn home_stopped() -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while a shard waited on it")
}

#[async_trait::async_trait]
impl HomeSide for LocalHome {
    async fn grant(&self, _key: CallKey, ask: GrantAsk) -> Result<Option<Granted>> { self.0.grant_for(ask, true).await }
    async fn grant_erase_xact(&self, _key: CallKey, ask: EraseXactAsk) -> Result<Option<EraseGrant>> { self.0.grant_erase_xact_for(ask, true).await }
    async fn ask_erase_turn(&self, _key: CallKey, ask: AskEraseTurn) -> Result<EraseTurnAnswer> { self.0.ask_erase_turn(ask) }
    async fn await_erase_turn(&self, ask: AwaitEraseTurn) -> Result<EraseTurnAnswer> { Ok(self.0.await_erase_turn(ask).await) }
    async fn withdraw_erase_turn(&self, ask: AwaitEraseTurn) -> Result<()> {
        self.0.withdraw_erase_turn(ask);
        Ok(())
    }
    async fn grant_xact(&self, _key: CallKey, ask: XactAsk) -> Result<Option<Granted>> { self.0.grant_xact_for(ask, true).await }
    async fn xact_ready(&self, v: Version) -> Result<()> { ShardPort::xact_ready(&*self.0, v).await }
    async fn xact_end(&self, v: Version) -> Result<XactEnd> { ShardPort::xact_end(&*self.0, v).await }
    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        OwnerPort::forwarded(&*self.0, shard, after, globals_after).await
    }
    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        OwnerPort::stream_round(&*self.0, shard, epoch, home_epoch).await
    }
    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { ShardPort::completeness(&*self.0, shard, through).await }
    async fn mark(&self, through: Version, principal: Option<[u8; 32]>) -> Result<Version> { ShardPort::mark(&*self.0, through, principal).await }
    async fn register(&self, held: Option<u64>) -> Result<Registration> { ShardPort::register(&*self.0, held).await }

    async fn attach(&self, shard: ShardId, _database: Uuid, log: Arc<dyn HomeLog>) -> Result<()> {
        self.0.read_own_log(shard, log);
        Ok(())
    }
    async fn home_epoch(&self) -> Result<WriterEpoch> { Ok(self.0.home_epoch()) }
    async fn ack_holds(&self, shard: ShardId) -> Result<bool> { Ok(self.0.ack_holds(shard)) }
    async fn handoff_trim_blocked(&self, _shard: ShardId) -> Result<bool> { Ok(self.0.handoff_trim_blocked()) }
    async fn read_floor(&self, shard: ShardId) -> Result<Option<Version>> { Ok(self.0.read_floor(shard)) }
    async fn take_read_lease(&self, shards: BTreeSet<ShardId>, at: Version) -> Result<ReadLeaseGrant> {
        ShardPort::take_read_lease(&*self.0, shards, at).await
    }
    async fn renew_read_lease(&self, id: u64) -> Result<ReadLeaseGrant> { ShardPort::renew_read_lease(&*self.0, id).await }
    async fn release_read_lease(&self, id: u64) -> Result<()> { ShardPort::release_read_lease(&*self.0, id).await }
    async fn reserve(&self, ask: ReserveAsk) -> Result<rtdb_typed::reservation::Grant> {
        self.0.reserve(ask.conflict, ask.requirement, ask.now, ask.deadline).await
    }
    async fn check_turn(&self, ask: TurnCheckAsk<'_>) -> Result<rtdb_typed::reservation::Check> {
        self.0.check_turn(ask.database, ask.principal, ask.turn, ask.now)
    }
    async fn order_turn(&self, ask: TurnAsk<'_>) -> Result<crate::TurnOrder> { OwnerPort::order_turn(&*self.0, ask).await }
    async fn finish_turn(&self, ticket: &rtdb_typed::reservation::Ticket) -> Result<()> { OwnerPort::finish_turn(&*self.0, ticket).await }
    async fn cut_time(&self, cut: Version) -> Result<Option<Timestamp>> { Ok(self.0.cut_time(cut)) }
    async fn custody_firing(&self, custodian: Option<Uuid>, interest: Uuid, place: &[u8]) -> Result<Option<Uuid>> {
        OwnerPort::custody_firing(&*self.0, custodian, interest, place).await
    }
    async fn certify_cut(&self) -> Result<Version> { self.0.certified_cut().await }
    async fn owed(&self, shard: ShardId) -> Result<Owing> {
        Ok(Owing { owes: self.0.owes(shard), lost_floor: self.0.lost_floor(shard) })
    }
    async fn mail(&self, shard: ShardId) -> Result<Vec<FrameBatch>> { Ok(self.0.take_mail(shard)) }
    async fn admit(&self, batch: &FrameBatch, on_behalf: bool) -> Result<()> { self.0.admit_own(batch, on_behalf).await }
    async fn landed(&self, shard: ShardId, frames: Vec<CommittedFrame>, released: Vec<Version>) -> Result<()> {
        self.0.landed_own(shard, &frames, &released);
        Ok(())
    }
    async fn refused(&self, batch: FrameBatch) -> Result<()> {
        self.0.refused_own(&batch);
        Ok(())
    }
    async fn release(&self, shard: ShardId, versions: Vec<Version>) -> Result<()> {
        self.0.release_own(shard, &versions);
        Ok(())
    }
    async fn lost(&self, shard: ShardId, versions: Vec<Version>) -> Result<()> {
        self.0.lost_own(shard, &versions);
        Ok(())
    }
    async fn remail(&self, shard: ShardId, batches: Vec<FrameBatch>) -> Result<()> {
        self.0.remail(shard, batches);
        Ok(())
    }
    async fn lost_mail(&self, shard: ShardId, batches: Vec<FrameBatch>) -> Result<()> {
        self.0.lost_mail_own(shard, batches);
        Ok(())
    }
    async fn resolve_lost(&self, shard: ShardId, read: Vec<CommittedFrame>, reported_above: Option<Version>) -> Result<()> {
        self.0.resolve_lost_own(shard, &read, reported_above);
        Ok(())
    }
    async fn reopened(
        &self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, landed: Vec<CommittedFrame>, owed: Vec<Version>,
    ) -> Result<()> {
        self.0.reopened_own(shard, epoch, home_epoch, after, &landed, owed)
    }
    async fn census_fence(&self) -> Result<Option<Timestamp>> {
        let fence = self.0.census_fence().await?;
        if let Some(fence) = fence {
            self.0.raise_commit_ts(fence);
        }
        Ok(fence)
    }
    async fn pushed(&self) -> Result<u64> { Ok(*self.0.pushed().borrow()) }
    async fn pushed_after(&self, seen: u64) -> Result<u64> {
        let mut pushed = self.0.pushed();
        let now = *pushed.borrow();
        if now != seen {
            return Ok(now);
        }
        pushed.changed().await.map_err(|_| home_stopped())?;
        let now = *pushed.borrow();
        Ok(now)
    }
    async fn registered(&self, shard: ShardId) -> Result<()> {
        self.0.registered(shard);
        Ok(())
    }
    async fn publish_shard_root(&self, shard: ShardId, epoch: u64, root: ShardRoot) -> Result<bool> {
        self.0.publish_shard_root(shard, epoch, root)
    }
    async fn staging_work(&self, shard: ShardId, epoch: u64) -> Result<Vec<StagingWork>> { self.0.staging_work(shard, epoch) }
    async fn staging_done(&self, shard: ShardId, epoch: u64, ids: Vec<rtdb_value::hash::Digest>) -> Result<()> {
        self.0.staging_done(shard, epoch, &ids)
    }
    async fn scope_work(&self, shard: ShardId, epoch: u64) -> Result<Vec<ScopeJobDue>> { self.0.scope_work(shard, epoch) }
    async fn scope_done(&self, shard: ShardId, epoch: u64, reports: Vec<(ScopeJobDue, JobsReport)>) -> Result<()> {
        self.0.scope_done(shard, epoch, reports)
    }
    async fn flush_work(&self, shard: ShardId, epoch: u64) -> Result<Option<Version>> { self.0.flush_work(shard, epoch) }
    async fn floor_work(&self, shard: ShardId, epoch: u64) -> Result<rtdb_writer::plane::NamedFloors> { self.0.floor_work(shard, epoch) }
    async fn floor_done(&self, shard: ShardId, epoch: u64, through: Version) -> Result<()> { self.0.floor_done(shard, epoch, through) }
    async fn register_segment(&self, registration: rtdb_history::mark_fold::SegmentEntry, seat: Option<String>) -> Result<()> {
        self.0.register_segment(registration, seat.as_deref()).await.map(drop)
    }
}

/// How many grant answers one shard's memo holds at most, beyond the keys in flight.
const MEMO_KEPT: usize = 256;

#[derive(Default)]
struct Ledger {
    /// A grant's answer by shard and key: a repeated key answers the same grant and takes no new version.
    grants: BTreeMap<ShardId, BTreeMap<u64, Arc<OnceCell<Option<Granted>>>>>,
    erase_grants: BTreeMap<ShardId, BTreeMap<u64, Arc<OnceCell<Option<EraseGrant>>>>>,
    erase_turns: BTreeMap<(ShardId, u64), BTreeMap<u64, Arc<OnceCell<EraseTurnAnswer>>>>,
    /// The batches home handed a shard and no report settled: handed again by the next `mail`.
    mail: BTreeMap<ShardId, Vec<FrameBatch>>,
}

fn versions_of(batch: &FrameBatch) -> Vec<Version> { batch.frames.iter().map(|frame| frame.version).collect() }

/// Home's side of a network of shards: [`HomeSide`] over [`Home`], where a repeated call is answered as the first was.
/// The transport service calls it; the tests call it directly.
pub struct HomeEndpoint {
    home: Arc<Home>,
    databases: Arc<dyn ShardDatabases>,
    local: LocalHome,
    ledger: Mutex<Ledger>,
}

impl HomeEndpoint {
    /// `databases` opens the read side of a shard's own database, as the home that serves it would.
    pub fn new(home: Arc<Home>, databases: Arc<dyn ShardDatabases>) -> Self {
        Self { local: LocalHome(Arc::clone(&home)), home, databases, ledger: Mutex::new(Ledger::default()) }
    }

    pub fn home(&self) -> &Arc<Home> { &self.home }

    /// The physical pool that holds this shard’s installed writer head.
    pub async fn owner_pool(&self, shard: ShardId) -> Result<Option<logkeeper_contract::PoolId>> {
        let Some(stream) = self.home.placement().stream_of(shard) else { return Ok(None) };
        Ok(self.databases.database_log(stream.database()).await?.map(|log| log.db.pool))
    }

    fn ledger(&self) -> std::sync::MutexGuard<'_, Ledger> { self.ledger.lock().unwrap_or_else(|error| error.into_inner()) }

    /// Registers the read side of `shard`'s own database `database`, opened here (the shard's writer is elsewhere).
    pub async fn attach_database(&self, shard: ShardId, database: Uuid) -> Result<()> {
        let log = self.databases.reader(database).await?;
        self.home.read_own_log(shard, log);
        Ok(())
    }

    fn cell(&self, shard: ShardId, key: CallKey) -> Arc<OnceCell<Option<Granted>>> {
        let mut ledger = self.ledger();
        let memo = ledger.grants.entry(shard).or_default();
        let kept = memo.split_off(&key.after);
        *memo = kept;
        while memo.len() >= MEMO_KEPT {
            memo.pop_first();
        }
        Arc::clone(memo.entry(key.id).or_default())
    }

    /// The grant already made under `key` for `shard`, if the endpoint holds it.
    fn remembered(&self, shard: ShardId, key: CallKey) -> Option<Granted> {
        let ledger = self.ledger();
        ledger.grants.get(&shard)?.get(&key.id)?.get().cloned().flatten()
    }

    /// Takes from `pending` the batches of `settled` that are still pending, in `settled`'s order.
    fn pending_of(&self, shard: ShardId, settled: Vec<FrameBatch>) -> Vec<FrameBatch> {
        let mut ledger = self.ledger();
        let pending = ledger.mail.entry(shard).or_default();
        let mut found = Vec::new();
        for batch in settled {
            let versions = versions_of(&batch);
            if let Some(at) = pending.iter().position(|held| versions_of(held) == versions) {
                found.push(pending.remove(at));
            }
        }
        found
    }
}

#[async_trait::async_trait]
impl HomeSide for HomeEndpoint {
    async fn grant(&self, key: CallKey, ask: GrantAsk) -> Result<Option<Granted>> {
        let cell = self.cell(ask.shard, key);
        let (epoch, seen) = (ask.home_epoch, ask.vector_seen);
        let mut reply = cell.get_or_try_init(|| self.local.grant(key, ask)).await?.clone();
        if let Some(granted) = &mut reply {
            granted.vector = self.home.grant_vector(epoch, seen);
        }
        Ok(reply)
    }

    async fn grant_batch(&self, key: CallKey, ask: GrantAsk, reports: Vec<Report>) -> Result<BatchGranted> {
        let (epoch, seen) = (ask.home_epoch, ask.vector_seen);
        let remembered = self.remembered(ask.shard, key);
        let mut reply = grant_batch_over(self, key, ask, reports, remembered).await?;
        if let Some(granted) = &mut reply.granted {
            granted.vector = self.home.grant_vector(epoch, seen);
        }
        Ok(reply)
    }

    async fn grant_erase_xact(&self, key: CallKey, ask: EraseXactAsk) -> Result<Option<EraseGrant>> {
        let cell = {
            let mut ledger = self.ledger();
            let memo = ledger.erase_grants.entry(ask.xact.shard).or_default();
            *memo = memo.split_off(&key.after);
            while !memo.contains_key(&key.id) && memo.len() >= MEMO_KEPT {
                memo.pop_first();
            }
            Arc::clone(memo.entry(key.id).or_default())
        };
        let (epoch, seen) = (ask.xact.home_epoch, ask.xact.vector_seen);
        let mut reply = cell.get_or_try_init(|| self.local.grant_erase_xact(key, ask)).await?.clone();
        if let Some(grant) = &mut reply {
            grant.granted_mut().vector = self.home.grant_vector(epoch, seen);
        }
        Ok(reply)
    }

    async fn ask_erase_turn(&self, key: CallKey, ask: AskEraseTurn) -> Result<EraseTurnAnswer> {
        let cell = {
            let mut ledger = self.ledger();
            let shard = ask.run.coordinator;
            let epoch = ask.coordinator_epoch;
            ledger.erase_turns.retain(|(owner, seat), _| *owner != shard || *seat >= epoch);
            let memo = ledger.erase_turns.entry((shard, epoch)).or_default();
            if !memo.contains_key(&key.id) && memo.len() >= MEMO_KEPT {
                memo.pop_first();
            }
            Arc::clone(memo.entry(key.id).or_default())
        };
        Ok(*cell.get_or_try_init(|| self.local.ask_erase_turn(key, ask)).await?)
    }

    async fn await_erase_turn(&self, ask: AwaitEraseTurn) -> Result<EraseTurnAnswer> { self.local.await_erase_turn(ask).await }
    async fn withdraw_erase_turn(&self, ask: AwaitEraseTurn) -> Result<()> { self.local.withdraw_erase_turn(ask).await }

    async fn grant_xact(&self, key: CallKey, ask: XactAsk) -> Result<Option<Granted>> {
        let cell = self.cell(ask.shard, key);
        let (epoch, seen) = (ask.home_epoch, ask.vector_seen);
        let mut reply = cell.get_or_try_init(|| self.local.grant_xact(key, ask)).await?.clone();
        if let Some(granted) = &mut reply {
            granted.vector = self.home.grant_vector(epoch, seen);
        }
        Ok(reply)
    }

    async fn xact_ready(&self, v: Version) -> Result<()> { self.local.xact_ready(v).await }
    async fn xact_end(&self, v: Version) -> Result<XactEnd> { self.local.xact_end(v).await }
    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        self.local.forwarded(shard, after, globals_after).await
    }
    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        self.local.stream_round(shard, epoch, home_epoch).await
    }
    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.local.completeness(shard, through).await }
    async fn mark(&self, through: Version, principal: Option<[u8; 32]>) -> Result<Version> { self.local.mark(through, principal).await }
    async fn register(&self, held: Option<u64>) -> Result<Registration> { self.local.register(held).await }
    async fn attach(&self, shard: ShardId, database: Uuid, log: Arc<dyn HomeLog>) -> Result<()> {
        self.local.attach(shard, database, log).await
    }
    async fn home_epoch(&self) -> Result<WriterEpoch> { self.local.home_epoch().await }
    async fn ack_holds(&self, shard: ShardId) -> Result<bool> { self.local.ack_holds(shard).await }
    async fn handoff_trim_blocked(&self, shard: ShardId) -> Result<bool> { self.local.handoff_trim_blocked(shard).await }
    async fn read_floor(&self, shard: ShardId) -> Result<Option<Version>> { self.local.read_floor(shard).await }
    async fn take_read_lease(&self, shards: BTreeSet<ShardId>, at: Version) -> Result<ReadLeaseGrant> {
        self.local.take_read_lease(shards, at).await
    }
    async fn renew_read_lease(&self, id: u64) -> Result<ReadLeaseGrant> { self.local.renew_read_lease(id).await }
    async fn release_read_lease(&self, id: u64) -> Result<()> { self.local.release_read_lease(id).await }
    async fn reserve(&self, ask: ReserveAsk) -> Result<rtdb_typed::reservation::Grant> { self.local.reserve(ask).await }
    async fn check_turn(&self, ask: TurnCheckAsk<'_>) -> Result<rtdb_typed::reservation::Check> { self.local.check_turn(ask).await }
    async fn order_turn(&self, ask: TurnAsk<'_>) -> Result<crate::TurnOrder> { self.local.order_turn(ask).await }
    async fn finish_turn(&self, ticket: &rtdb_typed::reservation::Ticket) -> Result<()> { self.local.finish_turn(ticket).await }
    async fn cut_time(&self, cut: Version) -> Result<Option<Timestamp>> { self.local.cut_time(cut).await }
    async fn custody_firing(&self, custodian: Option<Uuid>, interest: Uuid, place: &[u8]) -> Result<Option<Uuid>> {
        self.local.custody_firing(custodian, interest, place).await
    }
    async fn certify_cut(&self) -> Result<Version> { self.local.certify_cut().await }
    async fn owed(&self, shard: ShardId) -> Result<Owing> {
        let mut owing = self.local.owed(shard).await?;
        owing.owes |= self.ledger().mail.get(&shard).is_some_and(|pending| !pending.is_empty());
        Ok(owing)
    }

    async fn mail(&self, shard: ShardId) -> Result<Vec<FrameBatch>> {
        let fresh = self.home.take_mail(shard);
        let mut ledger = self.ledger();
        let pending = ledger.mail.entry(shard).or_default();
        pending.extend(fresh);
        Ok(pending.clone())
    }

    async fn admit(&self, batch: &FrameBatch, on_behalf: bool) -> Result<()> { self.local.admit(batch, on_behalf).await }

    async fn landed(&self, shard: ShardId, frames: Vec<CommittedFrame>, released: Vec<Version>) -> Result<()> {
        {
            let landed: Vec<Version> = frames.iter().map(|frame| frame.version).collect();
            let mut ledger = self.ledger();
            if let Some(pending) = ledger.mail.get_mut(&shard) {
                pending.retain(|batch| batch.frames.is_empty() || !batch.frames.iter().all(|frame| landed.contains(&frame.version)));
            }
        }
        self.local.landed(shard, frames, released).await
    }

    async fn refused(&self, batch: FrameBatch) -> Result<()> {
        let shard = batch.shard;
        match self.pending_of(shard, vec![batch]).pop() {
            Some(batch) => self.local.refused(batch).await,
            None => Ok(()),
        }
    }

    async fn release(&self, shard: ShardId, versions: Vec<Version>) -> Result<()> { self.local.release(shard, versions).await }
    async fn lost(&self, shard: ShardId, versions: Vec<Version>) -> Result<()> { self.local.lost(shard, versions).await }

    async fn remail(&self, shard: ShardId, batches: Vec<FrameBatch>) -> Result<()> {
        let pending = self.pending_of(shard, batches);
        if pending.is_empty() {
            return Ok(());
        }
        self.local.remail(shard, pending).await
    }

    async fn lost_mail(&self, shard: ShardId, batches: Vec<FrameBatch>) -> Result<()> {
        let pending = self.pending_of(shard, batches);
        if pending.is_empty() {
            return Ok(());
        }
        self.local.lost_mail(shard, pending).await
    }

    async fn resolve_lost(&self, shard: ShardId, read: Vec<CommittedFrame>, reported_above: Option<Version>) -> Result<()> {
        self.local.resolve_lost(shard, read, reported_above).await
    }

    async fn reopened(
        &self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, landed: Vec<CommittedFrame>, owed: Vec<Version>,
    ) -> Result<()> {
        // What the reopened stream holds settles the mail it already carries: a successor's port is not handed again a
        // copy its predecessor appended and never reported.
        {
            let held: Vec<Version> = landed.iter().map(|frame| frame.version).collect();
            let mut ledger = self.ledger();
            if let Some(pending) = ledger.mail.get_mut(&shard) {
                pending.retain(|batch| batch.frames.is_empty() || !batch.frames.iter().all(|frame| held.contains(&frame.version)));
            }
        }
        self.local.reopened(shard, epoch, home_epoch, after, landed, owed).await
    }

    async fn census_fence(&self) -> Result<Option<Timestamp>> { self.local.census_fence().await }
    async fn pushed(&self) -> Result<u64> { self.local.pushed().await }
    async fn pushed_after(&self, seen: u64) -> Result<u64> { self.local.pushed_after(seen).await }
    async fn registered(&self, shard: ShardId) -> Result<()> { self.local.registered(shard).await }
    async fn publish_shard_root(&self, shard: ShardId, epoch: u64, root: ShardRoot) -> Result<bool> {
        self.local.publish_shard_root(shard, epoch, root).await
    }
    async fn staging_work(&self, shard: ShardId, epoch: u64) -> Result<Vec<StagingWork>> { self.local.staging_work(shard, epoch).await }
    async fn staging_done(&self, shard: ShardId, epoch: u64, ids: Vec<rtdb_value::hash::Digest>) -> Result<()> {
        self.local.staging_done(shard, epoch, ids).await
    }
    async fn scope_work(&self, shard: ShardId, epoch: u64) -> Result<Vec<ScopeJobDue>> { self.local.scope_work(shard, epoch).await }
    async fn scope_done(&self, shard: ShardId, epoch: u64, reports: Vec<(ScopeJobDue, JobsReport)>) -> Result<()> {
        self.local.scope_done(shard, epoch, reports).await
    }
    async fn flush_work(&self, shard: ShardId, epoch: u64) -> Result<Option<Version>> { self.local.flush_work(shard, epoch).await }
    async fn floor_work(&self, shard: ShardId, epoch: u64) -> Result<rtdb_writer::plane::NamedFloors> { self.local.floor_work(shard, epoch).await }
    async fn floor_done(&self, shard: ShardId, epoch: u64, through: Version) -> Result<()> { self.local.floor_done(shard, epoch, through).await }
    async fn register_segment(&self, registration: rtdb_history::mark_fold::SegmentEntry, seat: Option<String>) -> Result<()> {
        self.local.register_segment(registration, seat).await
    }
}

/// Repeats a call whose reply was lost ([`is_peer_lost`]), `attempts` times at most, with the same arguments and so the
/// same key. Only liveness depends on the pause between attempts: what the call decides does not.
pub async fn resending<T, F, Fut>(attempts: usize, mut call: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let mut tried = 1;
    loop {
        match call().await {
            Err(error) if is_peer_lost(&error) && tried < attempts => {
                tried += 1;
                tokio::time::sleep(Duration::from_millis(10u64 << tried.min(6))).await;
            }
            answer => return answer,
        }
    }
}

/// A [`HomeSide`] transport made safe under a lost reply: each call is repeated, unchanged, while it answers
/// [`peer_lost`].
pub struct Resending<H> {
    inner: H,
    attempts: usize,
}

impl<H: HomeSide> Resending<H> {
    pub fn new(inner: H, attempts: usize) -> Self { Self { inner, attempts: attempts.max(1) } }
}

#[async_trait::async_trait]
impl<H: HomeSide> HomeSide for Resending<H> {
    async fn grant(&self, key: CallKey, ask: GrantAsk) -> Result<Option<Granted>> {
        resending(self.attempts, || self.inner.grant(key, ask.clone())).await
    }
    async fn grant_batch(&self, key: CallKey, ask: GrantAsk, reports: Vec<Report>) -> Result<BatchGranted> {
        resending(self.attempts, || self.inner.grant_batch(key, ask.clone(), reports.clone())).await
    }
    async fn submit_batch(&self, batch: FrameBatch, reports: Vec<Report>) -> Result<SubmitAnswer> {
        resending(self.attempts, || self.inner.submit_batch(batch.clone(), reports.clone())).await
    }
    async fn grant_erase_xact(&self, key: CallKey, ask: EraseXactAsk) -> Result<Option<EraseGrant>> {
        resending(self.attempts, || self.inner.grant_erase_xact(key, ask.clone())).await
    }
    async fn ask_erase_turn(&self, key: CallKey, ask: AskEraseTurn) -> Result<EraseTurnAnswer> {
        resending(self.attempts, || self.inner.ask_erase_turn(key, ask.clone())).await
    }
    async fn await_erase_turn(&self, ask: AwaitEraseTurn) -> Result<EraseTurnAnswer> {
        resending(self.attempts, || self.inner.await_erase_turn(ask)).await
    }
    async fn withdraw_erase_turn(&self, ask: AwaitEraseTurn) -> Result<()> {
        resending(self.attempts, || self.inner.withdraw_erase_turn(ask)).await
    }

    async fn grant_xact(&self, key: CallKey, ask: XactAsk) -> Result<Option<Granted>> {
        resending(self.attempts, || self.inner.grant_xact(key, ask.clone())).await
    }
    async fn xact_ready(&self, v: Version) -> Result<()> { resending(self.attempts, || self.inner.xact_ready(v)).await }
    async fn xact_end(&self, v: Version) -> Result<XactEnd> { resending(self.attempts, || self.inner.xact_end(v)).await }
    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        resending(self.attempts, || self.inner.forwarded(shard, after, globals_after)).await
    }
    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        resending(self.attempts, || self.inner.stream_round(shard, epoch, home_epoch)).await
    }
    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> {
        resending(self.attempts, || self.inner.completeness(shard, through)).await
    }
    async fn mark(&self, through: Version, principal: Option<[u8; 32]>) -> Result<Version> { resending(self.attempts, || self.inner.mark(through, principal)).await }
    async fn register(&self, held: Option<u64>) -> Result<Registration> {
        resending(self.attempts, || self.inner.register(held)).await
    }
    async fn attach(&self, shard: ShardId, database: Uuid, log: Arc<dyn HomeLog>) -> Result<()> {
        resending(self.attempts, || self.inner.attach(shard, database, Arc::clone(&log))).await
    }
    async fn home_epoch(&self) -> Result<WriterEpoch> { resending(self.attempts, || self.inner.home_epoch()).await }
    async fn ack_holds(&self, shard: ShardId) -> Result<bool> { resending(self.attempts, || self.inner.ack_holds(shard)).await }
    async fn handoff_trim_blocked(&self, shard: ShardId) -> Result<bool> { resending(self.attempts, || self.inner.handoff_trim_blocked(shard)).await }
    async fn read_floor(&self, shard: ShardId) -> Result<Option<Version>> { resending(self.attempts, || self.inner.read_floor(shard)).await }
    async fn take_read_lease(&self, shards: BTreeSet<ShardId>, at: Version) -> Result<ReadLeaseGrant> {
        resending(self.attempts, || self.inner.take_read_lease(shards.clone(), at)).await
    }
    async fn renew_read_lease(&self, id: u64) -> Result<ReadLeaseGrant> { resending(self.attempts, || self.inner.renew_read_lease(id)).await }
    async fn release_read_lease(&self, id: u64) -> Result<()> { resending(self.attempts, || self.inner.release_read_lease(id)).await }
    // A reservation is not idempotent: a repeat after a lost reply would issue a second turn, so it is made once, and the caller that
    // lost the reply reserves again, the lost turn lapsing at its own instant.
    async fn reserve(&self, ask: ReserveAsk) -> Result<rtdb_typed::reservation::Grant> { self.inner.reserve(ask).await }
    async fn check_turn(&self, ask: TurnCheckAsk<'_>) -> Result<rtdb_typed::reservation::Check> {
        resending(self.attempts, || self.inner.check_turn(ask)).await
    }
    async fn order_turn(&self, ask: TurnAsk<'_>) -> Result<crate::TurnOrder> { resending(self.attempts, || self.inner.order_turn(ask)).await }
    async fn finish_turn(&self, ticket: &rtdb_typed::reservation::Ticket) -> Result<()> {
        resending(self.attempts, || self.inner.finish_turn(ticket)).await
    }
    async fn cut_time(&self, cut: Version) -> Result<Option<Timestamp>> { resending(self.attempts, || self.inner.cut_time(cut)).await }
    async fn custody_firing(&self, custodian: Option<Uuid>, interest: Uuid, place: &[u8]) -> Result<Option<Uuid>> {
        resending(self.attempts, || self.inner.custody_firing(custodian, interest, place)).await
    }
    async fn certify_cut(&self) -> Result<Version> { resending(self.attempts, || self.inner.certify_cut()).await }
    async fn owed(&self, shard: ShardId) -> Result<Owing> { resending(self.attempts, || self.inner.owed(shard)).await }
    async fn mail(&self, shard: ShardId) -> Result<Vec<FrameBatch>> { resending(self.attempts, || self.inner.mail(shard)).await }
    async fn admit(&self, batch: &FrameBatch, on_behalf: bool) -> Result<()> {
        resending(self.attempts, || self.inner.admit(batch, on_behalf)).await
    }
    async fn landed(&self, shard: ShardId, frames: Vec<CommittedFrame>, released: Vec<Version>) -> Result<()> {
        resending(self.attempts, || self.inner.landed(shard, frames.clone(), released.clone())).await
    }
    async fn refused(&self, batch: FrameBatch) -> Result<()> { resending(self.attempts, || self.inner.refused(batch.clone())).await }
    async fn release(&self, shard: ShardId, versions: Vec<Version>) -> Result<()> {
        resending(self.attempts, || self.inner.release(shard, versions.clone())).await
    }
    async fn lost(&self, shard: ShardId, versions: Vec<Version>) -> Result<()> {
        resending(self.attempts, || self.inner.lost(shard, versions.clone())).await
    }
    async fn remail(&self, shard: ShardId, batches: Vec<FrameBatch>) -> Result<()> {
        resending(self.attempts, || self.inner.remail(shard, batches.clone())).await
    }
    async fn lost_mail(&self, shard: ShardId, batches: Vec<FrameBatch>) -> Result<()> {
        resending(self.attempts, || self.inner.lost_mail(shard, batches.clone())).await
    }
    async fn resolve_lost(&self, shard: ShardId, read: Vec<CommittedFrame>, reported_above: Option<Version>) -> Result<()> {
        resending(self.attempts, || self.inner.resolve_lost(shard, read.clone(), reported_above)).await
    }
    async fn reopened(
        &self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, landed: Vec<CommittedFrame>, owed: Vec<Version>,
    ) -> Result<()> {
        resending(self.attempts, || self.inner.reopened(shard, epoch, home_epoch, after, landed.clone(), owed.clone())).await
    }
    async fn census_fence(&self) -> Result<Option<Timestamp>> { resending(self.attempts, || self.inner.census_fence()).await }
    async fn pushed(&self) -> Result<u64> { resending(self.attempts, || self.inner.pushed()).await }
    async fn pushed_after(&self, seen: u64) -> Result<u64> { resending(self.attempts, || self.inner.pushed_after(seen)).await }
    async fn registered(&self, shard: ShardId) -> Result<()> { resending(self.attempts, || self.inner.registered(shard)).await }
    async fn publish_shard_root(&self, shard: ShardId, epoch: u64, root: ShardRoot) -> Result<bool> {
        resending(self.attempts, || self.inner.publish_shard_root(shard, epoch, root.clone())).await
    }
    async fn staging_work(&self, shard: ShardId, epoch: u64) -> Result<Vec<StagingWork>> {
        resending(self.attempts, || self.inner.staging_work(shard, epoch)).await
    }
    async fn staging_done(&self, shard: ShardId, epoch: u64, ids: Vec<rtdb_value::hash::Digest>) -> Result<()> {
        resending(self.attempts, || self.inner.staging_done(shard, epoch, ids.clone())).await
    }
    async fn scope_work(&self, shard: ShardId, epoch: u64) -> Result<Vec<ScopeJobDue>> {
        resending(self.attempts, || self.inner.scope_work(shard, epoch)).await
    }
    async fn scope_done(&self, shard: ShardId, epoch: u64, reports: Vec<(ScopeJobDue, JobsReport)>) -> Result<()> {
        resending(self.attempts, || self.inner.scope_done(shard, epoch, reports.clone())).await
    }
    async fn flush_work(&self, shard: ShardId, epoch: u64) -> Result<Option<Version>> {
        resending(self.attempts, || self.inner.flush_work(shard, epoch)).await
    }
    async fn floor_work(&self, shard: ShardId, epoch: u64) -> Result<rtdb_writer::plane::NamedFloors> {
        resending(self.attempts, || self.inner.floor_work(shard, epoch)).await
    }
    async fn floor_done(&self, shard: ShardId, epoch: u64, through: Version) -> Result<()> {
        resending(self.attempts, || self.inner.floor_done(shard, epoch, through)).await
    }
    async fn register_segment(&self, registration: rtdb_history::mark_fold::SegmentEntry, seat: Option<String>) -> Result<()> {
        resending(self.attempts, || self.inner.register_segment(registration, seat.clone())).await
    }
}

/// The [`ShardPort`] of a node that runs no writer of the database (SHARD-v2 §3): a follower or a feed on a pool node.
/// It reads home and asks it for a Mark or a registration; it owns no stream, so it grants nothing and submits nothing.
pub struct RemoteShardPort {
    home: Arc<dyn HomeSide>,
}

impl RemoteShardPort {
    pub fn new(home: Arc<dyn HomeSide>) -> Self { Self { home } }
}

fn owns_no_stream() -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "A node without a shard writer owns no stream to grant or submit")
}

#[async_trait::async_trait]
impl crate::OwnerPort for RemoteShardPort {
    async fn grant(&self, _ask: GrantAsk) -> Result<Granted> { Err(owns_no_stream()) }
    async fn submit(&self, _batch: FrameBatch) -> Result<Option<crate::Bound>> { Err(owns_no_stream()) }
    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        self.home.forwarded(shard, after, globals_after).await
    }
    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        self.home.stream_round(shard, epoch, home_epoch).await
    }
    async fn reserve(&self, ask: ReserveAsk) -> Result<rtdb_typed::reservation::Grant> { self.home.reserve(ask).await }
    async fn cut_time(&self, cut: Version) -> Result<Option<Timestamp>> { self.home.cut_time(cut).await }
    /// Read through home's seat of the pool (SHARD-v2 R73): a node that runs no writer reads no pool of its own.
    async fn custody_firing(&self, custodian: Option<Uuid>, interest: Uuid, place: &[u8]) -> Result<Option<Uuid>> {
        self.home.custody_firing(custodian, interest, place).await
    }
}

#[async_trait::async_trait]
impl ShardPort for RemoteShardPort {
    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.home.completeness(shard, through).await }
    async fn mark(&self, through: Version, principal: Option<[u8; 32]>) -> Result<Version> { self.home.mark(through, principal).await }
    async fn register(&self, held: Option<u64>) -> Result<Registration> { self.home.register(held).await }
    async fn take_read_lease(&self, shards: BTreeSet<ShardId>, at: Version) -> Result<ReadLeaseGrant> {
        self.home.take_read_lease(shards, at).await
    }
    async fn renew_read_lease(&self, id: u64) -> Result<ReadLeaseGrant> { self.home.renew_read_lease(id).await }
    async fn release_read_lease(&self, id: u64) -> Result<()> { self.home.release_read_lease(id).await }
    async fn certify_cut(&self) -> Result<Version> { self.home.certify_cut().await }
    async fn xact_ready(&self, v: Version) -> Result<()> { self.home.xact_ready(v).await }
    async fn xact_end(&self, v: Version) -> Result<XactEnd> { self.home.xact_end(v).await }
}

/// Which replies a [`LossyHome`] drops, and how many calls each method saw.
#[derive(Default)]
pub struct DropReplies {
    plan: Mutex<BTreeMap<&'static str, usize>>,
    calls: Mutex<BTreeMap<&'static str, usize>>,
    keys: Mutex<Vec<CallKey>>,
}

impl DropReplies {
    pub fn new() -> Arc<Self> { Arc::new(Self::default()) }

    /// Drops the replies of the next `times` calls of `method`: the calls run, and their callers see [`peer_lost`].
    pub fn drop_next(&self, method: &'static str, times: usize) {
        *self.plan.lock().unwrap_or_else(|error| error.into_inner()).entry(method).or_default() += times;
    }

    /// How many times `method` was called, dropped replies included.
    pub fn calls(&self, method: &'static str) -> usize {
        self.calls.lock().unwrap_or_else(|error| error.into_inner()).get(method).copied().unwrap_or(0)
    }

    /// The keys of the keyed calls that reached the endpoint, in order, repeats included.
    pub fn keys(&self) -> Vec<CallKey> { self.keys.lock().unwrap_or_else(|error| error.into_inner()).clone() }

    fn saw(&self, key: CallKey) { self.keys.lock().unwrap_or_else(|error| error.into_inner()).push(key); }

    fn reply_lost(&self, method: &'static str) -> bool {
        *self.calls.lock().unwrap_or_else(|error| error.into_inner()).entry(method).or_default() += 1;
        let mut plan = self.plan.lock().unwrap_or_else(|error| error.into_inner());
        match plan.get_mut(method) {
            Some(left) if *left > 0 => {
                *left -= 1;
                true
            }
            _ => false,
        }
    }
}

/// A [`HomeSide`] whose replies are lost as [`DropReplies`] plans: the call reaches `inner` and runs, and its caller is
/// told [`peer_lost`], as a network that loses a reply tells it. The fault decorator the idempotency tests run over.
pub struct LossyHome {
    inner: Arc<dyn HomeSide>,
    plan: Arc<DropReplies>,
}

impl LossyHome {
    pub fn new(inner: Arc<dyn HomeSide>, plan: Arc<DropReplies>) -> Self { Self { inner, plan } }
}

macro_rules! lossy {
    ($self:ident, $name:literal, $call:expr) => {{
        let answer = $call.await;
        if $self.plan.reply_lost($name) {
            return Err(peer_lost(concat!("The reply of ", $name, " was lost")));
        }
        answer
    }};
}

#[async_trait::async_trait]
impl HomeSide for LossyHome {
    async fn grant(&self, key: CallKey, ask: GrantAsk) -> Result<Option<Granted>> {
        self.plan.saw(key);
        lossy!(self, "grant", self.inner.grant(key, ask))
    }
    async fn grant_batch(&self, key: CallKey, ask: GrantAsk, reports: Vec<Report>) -> Result<BatchGranted> {
        self.plan.saw(key);
        lossy!(self, "grant_batch", self.inner.grant_batch(key, ask, reports))
    }
    async fn submit_batch(&self, batch: FrameBatch, reports: Vec<Report>) -> Result<SubmitAnswer> {
        lossy!(self, "submit_batch", self.inner.submit_batch(batch, reports))
    }
    async fn grant_erase_xact(&self, key: CallKey, ask: EraseXactAsk) -> Result<Option<EraseGrant>> {
        self.plan.saw(key);
        lossy!(self, "grant_erase_xact", self.inner.grant_erase_xact(key, ask))
    }
    async fn ask_erase_turn(&self, key: CallKey, ask: AskEraseTurn) -> Result<EraseTurnAnswer> { lossy!(self, "ask_erase_turn", self.inner.ask_erase_turn(key, ask)) }
    async fn await_erase_turn(&self, ask: AwaitEraseTurn) -> Result<EraseTurnAnswer> { lossy!(self, "await_erase_turn", self.inner.await_erase_turn(ask)) }
    async fn withdraw_erase_turn(&self, ask: AwaitEraseTurn) -> Result<()> { lossy!(self, "withdraw_erase_turn", self.inner.withdraw_erase_turn(ask)) }

    async fn grant_xact(&self, key: CallKey, ask: XactAsk) -> Result<Option<Granted>> {
        self.plan.saw(key);
        lossy!(self, "grant_xact", self.inner.grant_xact(key, ask))
    }
    async fn xact_ready(&self, v: Version) -> Result<()> { lossy!(self, "xact_ready", self.inner.xact_ready(v)) }
    async fn xact_end(&self, v: Version) -> Result<XactEnd> { lossy!(self, "xact_end", self.inner.xact_end(v)) }
    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        lossy!(self, "forwarded", self.inner.forwarded(shard, after, globals_after))
    }
    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        lossy!(self, "stream_round", self.inner.stream_round(shard, epoch, home_epoch))
    }
    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> {
        lossy!(self, "completeness", self.inner.completeness(shard, through))
    }
    async fn mark(&self, through: Version, principal: Option<[u8; 32]>) -> Result<Version> { lossy!(self, "mark", self.inner.mark(through, principal)) }
    async fn register(&self, held: Option<u64>) -> Result<Registration> { lossy!(self, "register", self.inner.register(held)) }
    async fn attach(&self, shard: ShardId, database: Uuid, log: Arc<dyn HomeLog>) -> Result<()> {
        lossy!(self, "attach", self.inner.attach(shard, database, log))
    }
    async fn home_epoch(&self) -> Result<WriterEpoch> { lossy!(self, "home_epoch", self.inner.home_epoch()) }
    async fn ack_holds(&self, shard: ShardId) -> Result<bool> { lossy!(self, "ack_holds", self.inner.ack_holds(shard)) }
    async fn handoff_trim_blocked(&self, shard: ShardId) -> Result<bool> { lossy!(self, "handoff_trim_blocked", self.inner.handoff_trim_blocked(shard)) }
    async fn read_floor(&self, shard: ShardId) -> Result<Option<Version>> { lossy!(self, "read_floor", self.inner.read_floor(shard)) }
    async fn take_read_lease(&self, shards: BTreeSet<ShardId>, at: Version) -> Result<ReadLeaseGrant> {
        lossy!(self, "take_read_lease", self.inner.take_read_lease(shards, at))
    }
    async fn renew_read_lease(&self, id: u64) -> Result<ReadLeaseGrant> { lossy!(self, "renew_read_lease", self.inner.renew_read_lease(id)) }
    async fn release_read_lease(&self, id: u64) -> Result<()> { lossy!(self, "release_read_lease", self.inner.release_read_lease(id)) }
    async fn reserve(&self, ask: ReserveAsk) -> Result<rtdb_typed::reservation::Grant> { lossy!(self, "reserve", self.inner.reserve(ask)) }
    async fn check_turn(&self, ask: TurnCheckAsk<'_>) -> Result<rtdb_typed::reservation::Check> { lossy!(self, "check_turn", self.inner.check_turn(ask)) }
    async fn order_turn(&self, ask: TurnAsk<'_>) -> Result<crate::TurnOrder> { lossy!(self, "order_turn", self.inner.order_turn(ask)) }
    async fn finish_turn(&self, ticket: &rtdb_typed::reservation::Ticket) -> Result<()> { lossy!(self, "finish_turn", self.inner.finish_turn(ticket)) }
    async fn cut_time(&self, cut: Version) -> Result<Option<Timestamp>> { lossy!(self, "cut_time", self.inner.cut_time(cut)) }
    async fn custody_firing(&self, custodian: Option<Uuid>, interest: Uuid, place: &[u8]) -> Result<Option<Uuid>> {
        lossy!(self, "custody_firing", self.inner.custody_firing(custodian, interest, place))
    }
    async fn certify_cut(&self) -> Result<Version> { lossy!(self, "certify_cut", self.inner.certify_cut()) }
    async fn owed(&self, shard: ShardId) -> Result<Owing> { lossy!(self, "owed", self.inner.owed(shard)) }
    async fn mail(&self, shard: ShardId) -> Result<Vec<FrameBatch>> { lossy!(self, "mail", self.inner.mail(shard)) }
    async fn admit(&self, batch: &FrameBatch, on_behalf: bool) -> Result<()> { lossy!(self, "admit", self.inner.admit(batch, on_behalf)) }
    async fn landed(&self, shard: ShardId, frames: Vec<CommittedFrame>, released: Vec<Version>) -> Result<()> {
        lossy!(self, "landed", self.inner.landed(shard, frames, released))
    }
    async fn refused(&self, batch: FrameBatch) -> Result<()> { lossy!(self, "refused", self.inner.refused(batch)) }
    async fn release(&self, shard: ShardId, versions: Vec<Version>) -> Result<()> {
        lossy!(self, "release", self.inner.release(shard, versions))
    }
    async fn lost(&self, shard: ShardId, versions: Vec<Version>) -> Result<()> { lossy!(self, "lost", self.inner.lost(shard, versions)) }
    async fn remail(&self, shard: ShardId, batches: Vec<FrameBatch>) -> Result<()> {
        lossy!(self, "remail", self.inner.remail(shard, batches))
    }
    async fn lost_mail(&self, shard: ShardId, batches: Vec<FrameBatch>) -> Result<()> {
        lossy!(self, "lost_mail", self.inner.lost_mail(shard, batches))
    }
    async fn resolve_lost(&self, shard: ShardId, read: Vec<CommittedFrame>, reported_above: Option<Version>) -> Result<()> {
        lossy!(self, "resolve_lost", self.inner.resolve_lost(shard, read, reported_above))
    }
    async fn reopened(
        &self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, landed: Vec<CommittedFrame>, owed: Vec<Version>,
    ) -> Result<()> {
        lossy!(self, "reopened", self.inner.reopened(shard, epoch, home_epoch, after, landed, owed))
    }
    async fn census_fence(&self) -> Result<Option<Timestamp>> { lossy!(self, "census_fence", self.inner.census_fence()) }
    async fn pushed(&self) -> Result<u64> { lossy!(self, "pushed", self.inner.pushed()) }
    async fn pushed_after(&self, seen: u64) -> Result<u64> { lossy!(self, "pushed_after", self.inner.pushed_after(seen)) }
    async fn registered(&self, shard: ShardId) -> Result<()> { lossy!(self, "registered", self.inner.registered(shard)) }
    async fn publish_shard_root(&self, shard: ShardId, epoch: u64, root: ShardRoot) -> Result<bool> {
        lossy!(self, "publish_shard_root", self.inner.publish_shard_root(shard, epoch, root))
    }
    async fn staging_work(&self, shard: ShardId, epoch: u64) -> Result<Vec<StagingWork>> {
        lossy!(self, "staging_work", self.inner.staging_work(shard, epoch))
    }
    async fn staging_done(&self, shard: ShardId, epoch: u64, ids: Vec<rtdb_value::hash::Digest>) -> Result<()> {
        lossy!(self, "staging_done", self.inner.staging_done(shard, epoch, ids))
    }
    async fn scope_work(&self, shard: ShardId, epoch: u64) -> Result<Vec<ScopeJobDue>> {
        lossy!(self, "scope_work", self.inner.scope_work(shard, epoch))
    }
    async fn scope_done(&self, shard: ShardId, epoch: u64, reports: Vec<(ScopeJobDue, JobsReport)>) -> Result<()> {
        lossy!(self, "scope_done", self.inner.scope_done(shard, epoch, reports))
    }
    async fn flush_work(&self, shard: ShardId, epoch: u64) -> Result<Option<Version>> {
        lossy!(self, "flush_work", self.inner.flush_work(shard, epoch))
    }
    async fn floor_work(&self, shard: ShardId, epoch: u64) -> Result<rtdb_writer::plane::NamedFloors> {
        lossy!(self, "floor_work", self.inner.floor_work(shard, epoch))
    }
    async fn floor_done(&self, shard: ShardId, epoch: u64, through: Version) -> Result<()> {
        lossy!(self, "floor_done", self.inner.floor_done(shard, epoch, through))
    }
    async fn register_segment(&self, registration: rtdb_history::mark_fold::SegmentEntry, seat: Option<String>) -> Result<()> {
        lossy!(self, "register_segment", self.inner.register_segment(registration, seat))
    }
}
