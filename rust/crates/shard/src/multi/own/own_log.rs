//! The port of a shard other than home (SHARD-v2 §2, SHARD-v1 §0, §9, V7, §6.8): a shard's stream lives in its own
//! Logkeeper database, which it appends its frames to itself, and it asks home only to sequence and to admit them.
//!
//! [`OwnLogPort`] is the [`ShardPort`] of such a shard. It asks home for grants, and appends each
//! batch to the shard's own log after home admitted it ([`Home::admit_own`]: epochs, grants, stream order) and reports
//! what landed ([`Home::landed_own`]), so home stays the sequencer and the authority of completeness (V5). Before any
//! append, grant or catch-up it appends the frames home owes the shard, in version order: a cross-shard participant's
//! `Slot` and its ending, and a new home's beacon (V7). The participant's own log takes them, at the versions home
//! chose, and their landing is the durability ack of §6.3 step 5.
//!
//! [`ShardDatabases`] creates, takes over and disposes of a shard's own database: born empty (`RootBasis::Empty`), a
//! sibling of home's under the same keepers. Taking one over seats a new writer and fences every earlier one, so an
//! append in flight through an earlier seat lands before the new seat's first, or never: what a reopened stream reads
//! back is final. A database at N = 1 never creates one.

use rtdb_fold_persisted::row_deadlines::HandedReactionLanes;
use std::{collections::{BTreeMap, BTreeSet, VecDeque}, sync::{Arc, Mutex, atomic::{AtomicU64, Ordering}}};

use logkeeper_contract::Lsn;
use rtdb_fold_persisted::{catalog::ShardRoot, head::HeadState};
use rtdb_format::log_record::{Record, shard::{ShardId, ShardRecord}};
use {rtdb_value::coord::WriterEpoch, rtdb_log::segment_log::{SegmentLogError, segment_log_error}};
use rtdb_value::{error::{Anomaly, Kind, Result, UnavailableKind}, coord::Version, timestamp::Timestamp};
use uuid::Uuid;

use crate::multi::home::{admit_terms, coordinates};
use crate::owner::home::log::{HomeAppended, HomeLog, LoggedFrame, MemoryHomeLog};
use crate::multi::remote::home_side::{BatchGranted, CallKey, HomeSide, LocalHome, Report, SubmitAnswer, is_peer_lost};
use crate::{Bound, CommittedFrame, FrameBatch, Forwarded, GrantAsk, Granted, Registration, Reopened, ShardPort, StreamRound, XactAsk};
use crate::multi::xacts::XactEnd;
use crate::{FailedOver, Home, Merged, ShardFlush, ShardWriter, StreamTail, retire, successor_node};
use crate::owner::writer::MergeRoot;

/// Creates, takes over and disposes of the shards' own Logkeeper databases (SHARD-v1 §9 stage 2).
#[async_trait::async_trait]
pub trait ShardDatabases: crate::HeldParts {
    /// Creates `database`, born empty (`RootBasis::Empty`), and seats its first writer: the log a shard moving to
    /// stage 2 appends its stream to.
    async fn create(&self, database: Uuid) -> Result<Arc<dyn HomeLog>>;

    /// Seats a new writer on `database`'s log and fences every earlier one: an append in flight through an earlier seat
    /// lands before the new seat's first, or never. A shard's failover (V9), and a writer's reopen after an append
    /// whose outcome it does not know, take its database over.
    async fn take_over(&self, database: Uuid) -> Result<Arc<dyn HomeLog>>;

    /// Ends `database`'s log for good (TERM-v1): its shard's stream went back to home's log, or home never placed the
    /// shard it was prepared for.
    async fn dispose(&self, database: Uuid) -> Result<()>;

    /// Records, before the `Place` that makes a catalog name them, that the catalog of `referrer`, a shard's own database, or
    /// home's for `None`, names objects whose collection `owner`, a giver's own database, governs (SHARD-v2 R60 P1 §6): a split's
    /// receiver lists its giver's files by reference, and a merge composes the giver's files into home's catalog. The owner's
    /// collection, which runs outside home, keeps what the referrer's current roots reach, and what home's do for a shard's
    /// database home's root of roots lists, while the reference stands ([`refer_to_giver`]).
    async fn reference(&self, referrer: Option<Uuid>, owner: Uuid) -> Result<()>;

    /// A read-only seat on `database`'s log, as a follower opens one (SHARD-v1 §4): it reads the stream back, and
    /// appends nothing.
    async fn reader(&self, database: Uuid) -> Result<Arc<dyn HomeLog>>;

    /// Finds the first continuing frame on the owner's version line at or above `from` and at or below `through`.
    /// Where `judge` supplies a fold digest, finds the Mark at `from` committing to it.
    async fn certificate_frame(
        &self, database: Uuid, shard: ShardId, from: Version, through: Version, judge: Option<[u8; 32]>,
    ) -> Result<Option<rtdb_history::certificate::SealedFrame>> {
        let _ = (database, shard, from, through, judge);
        Ok(None)
    }

    /// Trims `database`'s log below `root`, its shard's newest root, which home's published root of roots lists
    /// (SHARD-v1 §8 "Trim, stage 2"): every record at or below the root's `through`, a position of this log, may go,
    /// since the shard's replay resumes after it. The shard's replay starts above it.
    /// A log that keeps every record answers without trimming.
    async fn trim(&self, database: Uuid, root: &ShardRoot, home: &HeadState) -> Result<()> {
        let _ = (database, root, home);
        Ok(())
    }

    /// The version frontier of the newest published trim checkpoint in this own log.
    /// A database that has never been trimmed answers its initial floor.
    async fn retained_floor(&self, database: Uuid) -> Result<Version>;

    /// What `database`'s own storage has collected (SHARD-v2 R1 at N > 1, A21): the position of its own log strictly below
    /// which every copy is dropped and settled, as its head certifies it, or that the database is gone. A database that
    /// reports neither refuses, and the history floor receipt of its shard stays pending.
    async fn storage(&self, database: Uuid) -> Result<OwnStorage> {
        let _ = database;
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "These shard databases certify no collection"))
    }

    /// Drives the disposal of `database`, a retired shard database a merge gave back (SHARD-v2 R1): its log is ended if it
    /// is not yet, then disposed of through `reclaim` as every ended database is, each segment dropped through the
    /// drop-intent journal, cleanup finished and the permanent receipt published. Every step is idempotent and durable, so a
    /// repeat after a crash at any step resumes it. Answers whether the disposal settled; a database that drives nothing
    /// answers `false`.
    async fn drive_disposal(&self, database: Uuid, reclaim: &dyn rtdb_writer::reclaim::WriterReclaim) -> Result<bool> {
        let _ = (database, reclaim);
        Ok(false)
    }

    /// Pool deadline storage used to open the settled roots of a certified custodian.
    fn reaction_deadlines(&self) -> Option<&crate::DeadlineSink> { None }

    /// `database`'s Logkeeper log, in the pool it lies in now, which a collection pass runs over; `None` where the database
    /// has no log of its own to collect.
    async fn database_log(&self, database: Uuid) -> Result<Option<rtdb_log::DatabaseLog>> {
        let _ = database;
        Ok(None)
    }

    /// Reads the named successor from a checked Keeper End{Lost}.
    /// A readable head that has not sealed a loss yields no successor.
    /// A failed head read cannot certify absence.
    async fn sealed_loss_successor(&self, database: Uuid) -> Result<Option<Uuid>> {
        let _ = database;
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "These shard databases cannot check a sealed loss"))
    }

    /// Declares `lost`, an owner's database whose keepers are gone, lost to `successor` (SHARD-v2 R60 L1 steps 2 and 3): `successor`
    /// is born as every owner database is, `Cold` on the empty root with no writer (its shard opens from the root home's root of
    /// roots lists, never from a root object of its own), then `lost`'s head is sealed `End{Lost{successor}}` under `evidence` at
    /// its newest durable point, without a quorum fence. Idempotent: a head already sealed lost to `successor` answers it, and a
    /// successor already born is the birth that stands. A head sealed onward by a quorum lost nothing and is refused.
    async fn declare_lost(&self, lost: Uuid, successor: Uuid, evidence: logkeeper_contract::LossEvidence) -> Result<()> {
        let _ = (lost, successor, evidence);
        Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "These shard databases declare no loss"))
    }
}

/// The collection state of one shard database (SHARD-v2 R1, [`ShardDatabases::storage`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OwnStorage {
    /// Every copy strictly below this position of the database's own log is dropped and settled.
    Collected(Lsn),
    /// The database is erased: nothing of it is left to collect.
    Gone,
}

/// The code of a copied adopted tail past `U` (SHARD-v1 §8 merge step 2 in stage 2): the giver flushes first, so its tail
/// above its root is short, and the handoff is tried again.
pub const SHARD_TAIL_OVER_U: &str = "rtdb.shard/tail-over-u";

/// The port of a shard writing its own log (stage 2).
pub struct OwnLogPort {
    shard: ShardId,
    grant_vector: Mutex<crate::multi::monitor::grant_vector::OwnerGrantVector>,
    /// R87 X.37.5: the framed decisions this shard was granted as a coordinator, by `v`, with each holder's reserved slots
    /// ([`Granted::holders`]), until its own stream holds their `Xact` or their versions are released. Its V9′ answer to a
    /// resumed home lists those whose `Xact` the settled stream does not hold ([`OwnLogPort::undecided`]).
    undecided: Mutex<BTreeMap<Version, BTreeMap<ShardId, rtdb_format::log_record::shard::HolderSlots>>>,
    /// Home, which a home failover replaces ([`OwnLogPort::follow`]): in this process ([`LocalHome`]) or across the
    /// network.
    home: Mutex<FollowingHome>,
    databases: Arc<dyn ShardDatabases>,
    database: Uuid,
    /// The shard's own log, through the seat this port appends with; a reopen takes the database over.
    log: Mutex<Arc<dyn HomeLog>>,
    /// One append to the own log at a time, so the stream's frames land in version order (V1).
    appending: tokio::sync::Mutex<()>,
    /// The number of the last keyed call, and the numbers still in flight.
    calls: AtomicU64,
    in_flight: Mutex<BTreeSet<u64>>,
    /// What home has not been told yet, and the one task telling it.
    outbox: Mutex<VecDeque<Report>>,
    flushing: tokio::sync::Mutex<()>,
    /// The seat the `Place` that seated this shard's writer recorded, as this port's start read it (SHARD-v2 R4): what its
    /// segment registrations name (R79 §3.2). `None` for a shard that runs in home's process.
    seat: Option<String>,
}

struct FollowingHome {
    endpoint: Arc<dyn HomeSide>,
    received_through: Version,
}

/// R79 §3.2: an owner's segment registrations go to the home its port follows when it registers, as home's `OwnerSegment`
/// for the port's seat.
struct HomeRegistrar {
    home: Arc<dyn HomeSide>,
    seat: Option<String>,
}

impl rtdb_log::seat::SegmentRegistrar for HomeRegistrar {
    fn register(&self, registration: rtdb_history::mark_fold::SegmentEntry) -> futures::future::BoxFuture<'static, Result<()>> {
        let home = Arc::clone(&self.home);
        let seat = self.seat.clone();
        Box::pin(async move { home.register_segment(registration, seat).await })
    }
}

fn locked<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> { mutex.lock().unwrap_or_else(|error| error.into_inner()) }

impl OwnLogPort {

    /// The port of `shard`, whose stream lives in `database`, appended through `log`, the seat
    /// [`ShardDatabases::create`] or [`ShardDatabases::take_over`] gave. Registers the log with home, which reads a
    /// coordinator's installed end from it (§6.6).
    pub fn new(shard: ShardId, home: Arc<Home>, databases: Arc<dyn ShardDatabases>, database: Uuid, log: Arc<dyn HomeLog>) -> Self {
        home.attach_trim_storage(Arc::clone(&databases));
        home.read_own_log(shard, Arc::clone(&log));
        let seat = home.placement().seat_of(shard).map(str::to_owned);
        Self::seated(shard, Arc::new(LocalHome(home)), databases, database, log).at_seat(seat)
    }

    /// The port of a shard whose home is across the network: `home` is a transport client behind [`Resending`], which
    /// learns where the shard's database lives.
    pub async fn over(
        shard: ShardId, home: Arc<dyn HomeSide>, databases: Arc<dyn ShardDatabases>, database: Uuid, log: Arc<dyn HomeLog>,
    ) -> Result<Self> {
        home.attach(shard, database, Arc::clone(&log)).await?;
        // SHARD-v2 §7: a port registers the epoch of the home it turns to before it asks for a grant.
        home.registered(shard, Some(Version(0))).await?;
        Ok(Self::seated(shard, home, databases, database, log))
    }

    fn seated(shard: ShardId, home: Arc<dyn HomeSide>, databases: Arc<dyn ShardDatabases>, database: Uuid, log: Arc<dyn HomeLog>) -> Self {
        Self {
            shard, home: Mutex::new(FollowingHome { endpoint: home, received_through: Version(0) }), databases, database, log: Mutex::new(log), appending: tokio::sync::Mutex::new(()),
            calls: AtomicU64::new(0), in_flight: Mutex::new(BTreeSet::new()), outbox: Mutex::new(VecDeque::new()),
            flushing: tokio::sync::Mutex::new(()), seat: None, grant_vector: Mutex::default(), undecided: Mutex::default(),
        }
    }

    /// This port at `seat`, the node its shard's `Place` seated it on (SHARD-v2 R4), which its segment registrations name
    /// (R79 §3.2).
    pub fn at_seat(self, seat: Option<String>) -> Self { Self { seat, ..self } }

    /// The database the shard's stream lives in.
    pub fn database(&self) -> Uuid { self.database }

    /// Turns to `home`, the home that took over (V7): it owes this shard a beacon, which the port's next call appends.
    /// The append boundary settles an old-endpoint submission before the replacement reads the owner stream.
    /// The shard registers the new home's epoch with it (SHARD-v2 §7): home grants nothing until every shard did.
    pub async fn follow(&self, home: Arc<Home>) -> Result<()> {
        let _appending = self.appending.lock().await;
        self.log().settled_end().await?;
        home.attach_trim_storage(Arc::clone(&self.databases));
        home.read_own_log(self.shard, self.log());
        // R87 X.37.5: the coordinator's V9′ answer, after its in-flight settlement and before it registers.
        home.undecided_grants(self.shard, self.undecided().await?)?;
        let received_through = self.follow_home(Arc::new(LocalHome(Arc::clone(&home))));
        home.register_owner_ranges(self.shard, Some(received_through)).await
    }

    /// [`OwnLogPort::follow`] for a home across the network.
    pub async fn follow_remote(&self, home: Arc<dyn HomeSide>) -> Result<()> {
        let _appending = self.appending.lock().await;
        self.log().settled_end().await?;
        home.attach(self.shard, self.database, self.log()).await?;
        let received_through = self.follow_home(Arc::clone(&home));
        // R87 X.37.5: the coordinator's V9′ answer, after its in-flight settlement and before it registers.
        home.undecided_grants(self.shard, self.undecided().await?).await?;
        home.registered(self.shard, Some(received_through)).await
    }

    /// R87 X.37.5: this coordinator's undecided grants, the V9′ answer a resumed home folds (X.37.2): every framed decision it
    /// was granted whose `Xact` its own settled stream does not hold, with each holder's reserved slots. The caller holds the
    /// append boundary and settled the stream's end, so no `Xact` lands meanwhile. A grant whose `Xact` the stream holds is
    /// decided, and forgotten here.
    async fn undecided(&self) -> Result<Vec<crate::UndecidedGrant>> {
        let Some(first) = locked(&self.undecided).keys().next().copied() else { return Ok(Vec::new()) };
        let decided: BTreeSet<Version> = self.log().stream_end(self.shard, Version(first.0.saturating_sub(1))).await?.into_iter()
            .filter_map(|frame| match frame.record {
                Record::Shard(ShardRecord::Xact { v, .. }) => Some(Version(v)),
                _ => None,
            }).collect();
        let mut undecided = locked(&self.undecided);
        undecided.retain(|v, _| !decided.contains(v));
        Ok(undecided.iter().map(|(&v, holders)| crate::UndecidedGrant { v, holders: holders.clone() }).collect())
    }

    /// R87 X.37.5: notes a framed decision this coordinator was granted, until its `Xact` lands or its versions are released.
    fn note_undecided(&self, granted: &Granted) {
        if granted.holders.is_empty() {
            return;
        }
        if let Some(decision) = granted.grants.iter().rev().find(|grant| grant.terminal.is_some()) {
            locked(&self.undecided).insert(decision.version, granted.holders.clone());
        }
    }

    /// R87 X.37.5: forgets the undecided grants `frames` decide, and those whose decision versions `released` names.
    fn forget_undecided(&self, frames: &[crate::ShardFrame], released: &[Version]) {
        let mut undecided = locked(&self.undecided);
        if undecided.is_empty() {
            return;
        }
        for frame in frames {
            if let Record::Shard(ShardRecord::Xact { v, .. }) = &frame.record {
                undecided.remove(&Version(*v));
            }
        }
        undecided.retain(|v, _| !released.contains(v) && v.0.checked_add(1).is_none_or(|decision| !released.contains(&Version(decision))));
    }

    pub(in crate::multi) async fn report_barred_loss_evidence(&self, home: &Arc<Home>) -> Result<()> {
        let _appending = self.appending.lock().await;
        self.log().settled_end().await?;
        home.register_barred_owner_evidence(self.shard).await.map(drop)
    }

    fn follow_home(&self, endpoint: Arc<dyn HomeSide>) -> Version {
        let mut home = locked(&self.home);
        *locked(&self.grant_vector) = Default::default();
        home.endpoint = endpoint;
        home.received_through
    }

    /// Receiving the answer and fencing the old endpoint at registration share one lock.
    fn receive_grant(&self, endpoint: &Arc<dyn HomeSide>, reply: &mut Granted) -> Result<()> {
        let mut home = locked(&self.home);
        if !Arc::ptr_eq(&home.endpoint, endpoint) {
            return Err(Anomaly::from_code(crate::errors::SHARD_STALE, "Home changed before its grant arrived"));
        }
        if let Some(last) = reply.grants.last() {
            home.received_through = home.received_through.max(last.terminal.unwrap_or(last.version));
        }
        if let Some(update) = reply.vector.take() {
            locked(&self.grant_vector).apply(update);
        }
        Ok(())
    }

    fn home(&self) -> Arc<dyn HomeSide> { Arc::clone(&locked(&self.home).endpoint) }

    pub(crate) fn log(&self) -> Arc<dyn HomeLog> { Arc::clone(&locked(&self.log)) }

    /// Runs `call` under a fresh key, kept in flight until it answers, so the endpoint forgets no answer a retry may
    /// still need.
    async fn keyed<T, Fut: std::future::Future<Output = Result<T>>>(&self, call: impl FnOnce(CallKey) -> Fut) -> Result<T> {
        let key = {
            let mut flying = locked(&self.in_flight);
            let id = self.calls.fetch_add(1, Ordering::Relaxed) + 1;
            flying.insert(id);
            CallKey { id, after: flying.first().copied().unwrap_or(id) }
        };
        let answer = call(key).await;
        locked(&self.in_flight).remove(&key.id);
        answer
    }

    /// Queues `report` for home and sends everything queued, in order. A failure leaves what was not sent queued, to be
    /// sent before the port's next call goes on.
    async fn report(&self, report: Report) -> Result<()> {
        locked(&self.outbox).push_back(report);
        self.flush().await
    }

    fn queued(&self) -> Option<Report> { locked(&self.outbox).front().cloned() }

    async fn flush(&self) -> Result<()> {
        let _flushing = self.flushing.lock().await;
        while let Some(report) = self.queued() {
            let home = self.home();
            report.send(&*home, self.shard).await?;
            locked(&self.outbox).pop_front();
        }
        Ok(())
    }

    /// One [`HomeSide::grant_batch`] under a fresh key, carrying the reports queued so far; those it carried are sent
    /// once it answers, and stay queued if it fails.
    async fn granting(&self, home: &Arc<dyn HomeSide>, ask: &GrantAsk) -> Result<BatchGranted> {
        let _flushing = self.flushing.lock().await;
        let reports: Vec<Report> = locked(&self.outbox).iter().cloned().collect();
        let carried = reports.len();
        let vector_seen = locked(&self.grant_vector).seen(ask.home_epoch);
        let ask = GrantAsk { vector_seen, ..ask.clone() };
        let mut answer = self.keyed(|key| home.grant_batch(key, ask, reports)).await?;
        if let Some(granted) = &mut answer.granted {
            self.receive_grant(home, granted)?;
        }
        let mut outbox = locked(&self.outbox);
        for _ in 0..carried {
            outbox.pop_front();
        }
        Ok(answer)
    }

    /// One [`HomeSide::submit_batch`] carrying the reports queued so far; those it carried are sent once it answers, and
    /// stay queued if it fails.
    async fn submitting(&self, home: &Arc<dyn HomeSide>, batch: &FrameBatch) -> Result<SubmitAnswer> {
        let _flushing = self.flushing.lock().await;
        let reports: Vec<Report> = locked(&self.outbox).iter().cloned().collect();
        let carried = reports.len();
        let answer = home.submit_batch(batch.clone(), reports).await?;
        let mut outbox = locked(&self.outbox);
        for _ in 0..carried {
            outbox.pop_front();
        }
        Ok(answer)
    }

    /// Resolves every lost append to the shard's own log, then appends the frames home owes the shard, in order (§6.8,
    /// V7), until it owes none.
    async fn deliver(&self) -> Result<()> {
        self.flush().await?;
        let home = self.home();
        // X1: the holds home sends this shard are acknowledged as the port takes them.
        home.ack_holds(self.shard).await?;
        let owing = home.owed(self.shard).await?;
        if !owing.owes && owing.lost_floor.is_none() {
            return Ok(());
        }
        let _appending = self.appending.lock().await;
        self.recover_held(&home).await?;
        self.deliver_held(&home, None).await
    }

    /// Resolves every lost append to the shard's own log, without the writer's reopen (SHARD-v1 §3,
    /// V5, V9): a writer whose lane is idle, or one that died, never reopens, and a frame home owed it was never the
    /// writer's to reopen. The port takes the shard's database over, which fences every earlier seat, its own
    /// included, so nothing lost lands after; it reads the stream back above the lowest lost version and reports it to
    /// home ([`HomeSide::resolve_lost`]): a lost frame the log holds landed, and one it does not hold never will. The
    /// shard's epoch stays: the takeover is the fence. Nothing to do when nothing is lost.
    pub async fn recover_lost(&self) -> Result<()> {
        let _appending = self.appending.lock().await;
        self.flush().await?;
        self.recover_held(&self.home()).await
    }

    /// [`OwnLogPort::recover_lost`] while this port holds the append.
    async fn recover_held(&self, home: &Arc<dyn HomeSide>) -> Result<()> {
        let Some(floor) = home.owed(self.shard).await?.lost_floor else { return Ok(()) };
        let log = self.databases.take_over(self.database).await?;
        *locked(&self.log) = Arc::clone(&log);
        home.attach(self.shard, self.database, Arc::clone(&log)).await?;
        let read = log.stream_end(self.shard, floor).await?;
        home.resolve_lost(self.shard, read, None).await
    }

    /// [`OwnLogPort::deliver`] while this port holds the append. A batch home refuses is reported refused, and home owes
    /// what it covered again; an append that fails with its outcome unknown is lost, with the rest of the mail, and the
    /// port resolves it at once ([`OwnLogPort::recover_lost`]), so what did not land is owed again, and delivers what
    /// home owes then; a second loss in one call fails it, and the port's next call resolves it. A call to home that
    /// is lost leaves the mail pending at home, which hands it again once the port's reports reached it.
    async fn deliver_held(&self, home: &Arc<dyn HomeSide>, mut first: Option<Vec<FrameBatch>>) -> Result<()> {
        let mut recovered = false;
        loop {
            // `first` is the mail a batched grant brought with its answer, after the reports it carried.
            let mail = match first.take() {
                Some(mail) => mail,
                None => {
                    self.flush().await?;
                    home.mail(self.shard).await?
                }
            };
            if mail.is_empty() {
                return Ok(());
            }
            let mut mail = mail.into_iter();
            while let Some(batch) = mail.next() {
                match home.admit(&batch, true).await {
                    Ok(()) => {}
                    Err(error) if is_peer_lost(&error) => return Err(error),
                    Err(_) => {
                        self.report(Report::Refused(batch)).await?;
                        continue;
                    }
                }
                match self.append(&batch).await {
                    Ok((frames, _)) => self.report(Report::Landed { frames, released: Vec::new() }).await?,
                    // A fenced seat appended nothing, and a successor's port appends what home owes the shard: the
                    // mail goes back to home, in order.
                    Err(error) if crate::is_fenced(&error) => {
                        drop(self.report(Report::Remail(std::iter::once(batch).chain(mail).collect())).await);
                        return Err(error);
                    }
                    Err(error) => {
                        // What was not tried is lost with it: it is owed again once the stream's end is known.
                        self.report(Report::LostMail(std::iter::once(batch).chain(mail).collect())).await?;
                        if recovered || self.recover_held(home).await.is_err() {
                            return Err(error);
                        }
                        recovered = true;
                        break;
                    }
                }
            }
        }
    }

    /// Checks the owner's append round after Home's admission (R87 §2.1 M5a).
    async fn admit_append(&self, batch: &FrameBatch) -> Result<()> {
        if batch.frames.is_empty() {
            return Ok(());
        }
        let log = self.log();
        if let Some(fence) = log.census_fence().await?
            && batch.frames.iter().any(|frame| {
                rtdb_writer::writer::record_min_commit_ts(&frame.record, &frame.sections).is_some_and(|ts| ts < fence)
            })
        {
            return Err(Anomaly::from_code(crate::errors::SHARD_STALE,
                "The census read fence advanced past the grant's commit time"));
        }
        admit_terms(batch, log.witnessed_lower())
    }

    /// Appends `batch`'s frames to the own log as one group at consecutive positions, each sealed under the shard's
    /// epochs with its version as its offset (§11 F2), and answers the frames as committed and the append's seal.
    async fn append(&self, batch: &FrameBatch) -> Result<(Vec<CommittedFrame>, HomeAppended)> {
        let log = self.log();
        let first = log.next();
        let logged = batch.frames.iter().enumerate().map(|(offset, frame)| {
            let at = Lsn(first.0 + offset as u64);
            // The owner's own decisions carry their automatic-expiry delta to this append (SHARD-v2 R69); mail from home carries none.
            coordinates(batch, frame.version, at).map(|coordinates| LoggedFrame {
                coordinates, record: frame.record.clone(), sections: frame.sections.clone(), expiries: frame.expiries.clone(),
                guarded: frame.guarded.clone(), tenancy: None, hold_mask: frame.hold_mask.clone(), time: frame.time,
            })
        }).collect::<Result<Vec<_>>>()?;
        // R79 §3.2 (S2, CR9): the segment the log appends to is registered with home under the batch's epoch before any frame
        // lands there; the registration is a no-op once it stands, and a roll in place registers its fresh segment itself.
        let registrar = Arc::new(HomeRegistrar { home: self.home(), seat: self.seat.clone() });
        log.register_owner(registrar, batch.shard, batch.epoch).await?;
        let appended = if logged.iter().any(|frame| matches!(
            frame.record, Record::Shard(ShardRecord::Copy { .. } | ShardRecord::Held { .. })
        )) {
            Self::append_xact_batch(log.as_ref(), first, logged).await?
        } else {
            log.append(logged).await?
        };
        let frames = batch.frames.iter().enumerate()
            .map(|(offset, frame)| CommittedFrame {
                version: frame.version, lsn: Lsn(first.0 + offset as u64), record: frame.record.clone(),
                sections: frame.sections.clone(),
            })
            .collect();
        Ok((frames, appended))
    }

    /// SL′: the recovered end covers a prefix of complete keeper batches.
    /// Retry the remaining frames at their original addresses on the same seat.
    pub(in crate::multi) async fn append_xact_batch(log: &dyn HomeLog, first: Lsn, frames: Vec<LoggedFrame>) -> Result<HomeAppended> {
        let past = first.0.checked_add(frames.len() as u64).ok_or_else(|| Anomaly::from_code(
            rtdb_log::errors::LOG_CORRUPTED, "The participant append crosses the end of the log position line"))?;
        let unknown = match log.append(frames.clone()).await {
            Err(error) if error.is(&Kind::Unavailable(UnavailableKind::Unavailable)) => error,
            outcome => return outcome,
        };
        let Some(recovered) = log.recover_append(first).await.map_err(|_| unknown.clone())? else { return Err(unknown) };
        if recovered.end.0 >= past {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                "The settled participant stream ends beyond the submitted frames"));
        }
        let retry = Lsn(recovered.end.0 + 1);
        if retry.0 == past {
            return recovered.appended.ok_or_else(|| Anomaly::from_code(
                rtdb_log::errors::LOG_CORRUPTED, "The recovered participant append has no seal"));
        }
        if retry < first || log.next() != retry {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                "The settled participant stream did not resume at its first unsettled address"));
        }
        let landed = (retry.0 - first.0) as usize;
        log.append(frames[landed..].to_vec()).await
    }

    /// Waits on `wait`, home's answer, appending what home owes the shard whenever home owes it more: a participant's
    /// copy of a cross-shard transaction is among them.
    async fn delivering<T, F, Fut>(&self, wait: F) -> Result<T>
    where
        F: Fn(Arc<dyn HomeSide>) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        loop {
            let home = self.home();
            let seen = home.pushed().await?;
            self.deliver().await?;
            tokio::select! {
                answer = wait(Arc::clone(&home)) => return answer,
                pushed = home.pushed_after(seen) => { pushed?; }
            }
        }
    }
}

#[async_trait::async_trait]
impl crate::OwnerPort for OwnLogPort {
    async fn confirm_lease_epoch(&self) -> Result<WriterEpoch> { self.log().confirm_lease_epoch().await }

    fn hold_gate(&self) -> Option<Arc<rtdb_unit_store::crypt::lineage::hold_fence::HoldGate>> { self.log().hold_gate() }


    async fn stage_erased_reactions(&self, shard: ShardId, erased: Vec<rtdb_writer::writer::row_deadlines::ErasedReactions>) -> Result<()> {
        self.log().stage_erased_reactions(shard, erased).await
    }

    async fn stage_automatic_expiries(&self, edits: Vec<rtdb_writer::writer::row_deadlines::AutomaticExpiryEdits>) -> Result<()> {
        self.log().stage_automatic_expiries(edits).await
    }

    async fn fired_automatic_expiries(&self, through: Timestamp, limit: std::num::NonZeroUsize, after: Option<&rtdb_fold_persisted::row_deadlines::ExpiryDeadline>) -> Result<Vec<rtdb_fold_persisted::row_deadlines::ExpiryDeadline>> {
        self.log().fired_automatic_expiries(through, limit, after).await
    }

    async fn next_automatic_expiry(&self) -> Result<Option<Timestamp>> { self.log().next_automatic_expiry().await }

    /// A fresh keeper round of this shard's own log (SHARD-v2 R69, §6).
    async fn keeper_lower(&self) -> Result<Timestamp> {
        Ok(self.log().commit_window(Timestamp::MAX).await?.0)
    }

    /// Reads the owner database's custody through this shard's own seat of the pool (SHARD-v2 R73).
    async fn custody_firing(&self, custodian: Option<Uuid>, interest: Uuid, place: &[u8]) -> Result<Option<Uuid>> {
        self.log().custody_firing(custodian, interest, place).await
    }

    /// One call to home per ask: the reports not yet sent, the hold acknowledgement and the grant travel together, and
    /// what home owes the shard instead of a grant comes back with the answer ([`HomeSide::grant_batch`]).
    async fn grant(&self, ask: GrantAsk) -> Result<Granted> {
        loop {
            let home = self.home();
            let BatchGranted { granted, mail, lost_floor } = self.granting(&home, &ask).await?;
            if let Some(granted) = granted {
                return Ok(granted);
            }
            if lost_floor.is_some() {
                let _appending = self.appending.lock().await;
                self.recover_held(&home).await?;
            }
            if !mail.is_empty() {
                let _appending = self.appending.lock().await;
                self.deliver_held(&home, Some(mail)).await?;
            }
        }
    }

    /// Admits `batch` with home, appends it to the shard's own log and reports it landed. Home's refusal appends
    /// nothing and releases the batch's versions; an append that fails leaves its outcome unknown, and the stream goes
    /// on above its versions, the shard complete through none of them, until the writer reopens it or the port's next
    /// call resolves it ([`OwnLogPort::recover_lost`]). What the port could not tell home stays queued, and goes first
    /// at its next call.
    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> {
        let _appending = self.appending.lock().await;
        let home = self.home();
        let versions: Vec<Version> = batch.frames.iter().map(|frame| frame.version).chain(batch.released.iter().copied()).collect();
        // One call carries what the port owes Home, and answers with any outstanding work before admission.
        // Settle any lost appends and mail, then admit the final round before appending locally.
        let admitted = loop {
            match self.submitting(&home, &batch).await {
                Err(error) => break Err(error),
                Ok(answer) if answer.lost_floor.is_some() => self.recover_held(&home).await?,
                Ok(answer) if !answer.mail.is_empty() => self.deliver_held(&home, Some(answer.mail)).await?,
                Ok(_) => break self.admit_append(&batch).await,
            }
        };
        if admitted.is_err() {
            self.forget_undecided(&[], &versions);
        }
        if let Err(error) = admitted {
            drop(self.report(Report::Release(versions)).await);
            return Err(error);
        }
        if batch.frames.is_empty() {
            self.forget_undecided(&[], &batch.released);
            drop(self.report(Report::Landed { frames: Vec::new(), released: batch.released.clone() }).await);
            return Ok(None);
        }
        match self.append(&batch).await {
            Ok((frames, HomeAppended { seal, upper })) => {
                self.forget_undecided(&batch.frames, &batch.released);
                let last = frames.last().map(|frame| (frame.lsn, frame.version));
                drop(self.report(Report::Landed { frames, released: batch.released.clone() }).await);
                Ok(last.map(|(lsn, through)| Bound { lsn, seal, through, upper }))
            }
            Err(error) if crate::owner::port::is_hold_gate_refusal(&error) => {
                let release = crate::owner::port::hold_gate_releases(&batch);
                drop(self.report(Report::Release(release)).await);
                self.forget_undecided(&[], &crate::owner::port::hold_gate_releases(&batch));
                Err(error)
            }
            Err(error) => {
                let written: Vec<Version> = batch.frames.iter().map(|frame| frame.version).collect();
                locked(&self.outbox).push_back(Report::Lost(written));
                drop(self.report(Report::Release(batch.released.clone())).await);
                Err(error)
            }
        }
    }

    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        self.deliver().await?;
        self.home().forwarded(shard, after, globals_after).await
    }

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        self.home().stream_round(shard, epoch, home_epoch).await
    }

    /// The keepers' witness at the shard's own appends, where its checks that stay with the appender are decided (§5).
    fn witnessed_lower(&self) -> Timestamp { self.log().witnessed_lower() }


    async fn order_turn(&self, ask: crate::TurnAsk<'_>) -> Result<crate::TurnOrder> { self.home().order_turn(ask).await }

    async fn check_turn(&self, ask: crate::TurnCheckAsk<'_>) -> Result<rtdb_typed::reservation::Check> { self.home().check_turn(ask).await }

    async fn reserve(&self, ask: crate::ReserveAsk) -> Result<rtdb_typed::reservation::Grant> { self.home().reserve(ask).await }

    async fn finish_turn(&self, ticket: &rtdb_typed::reservation::Ticket) -> Result<()> { self.home().finish_turn(ticket).await }

    async fn cut_time(&self, cut: Version) -> Result<Option<Timestamp>> { self.home().cut_time(cut).await }

    /// Takes the shard's own database over, so nothing appended through the old seat lands after this, reads its
    /// stream's frames above `after` where they lie, and reports them to home with the versions it is granted again.
    /// The shard's epoch stays: the takeover is the fence (V9). A frame home owed whose append was lost is reported
    /// landed if the log holds it and refused otherwise, so home owes it again.
    async fn reopen(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, owed: Vec<Version>) -> Result<Reopened> {
        let _appending = self.appending.lock().await;
        self.flush().await?;
        let home = self.home();
        let log = self.databases.take_over(self.database).await?;
        *locked(&self.log) = Arc::clone(&log);
        home.attach(shard, self.database, Arc::clone(&log)).await?;
        let lost = home.owed(shard).await?.lost_floor;
        let floor = lost.map_or(after, |lost| after.min(lost));
        let read = log.stream_end(shard, floor).await?;
        let landed: Vec<CommittedFrame> = read.iter().filter(|frame| frame.version > after).cloned().collect();
        home.reopened(shard, epoch, home_epoch, after, landed.clone(), owed).await?;
        // Every lost append is resolved from what the log holds; those above `after` were reported with `landed`.
        home.resolve_lost(shard, read, Some(after)).await?;
        Ok(Reopened { epoch, landed })
    }
}

#[async_trait::async_trait]
impl ShardPort for OwnLogPort {
    /// Carries the moved places' deadline slots into this shard's own database (SHARD-v2 R12).
    async fn adopt_slots(&self, moved: &crate::MovedPlaces, slots: crate::DeadlineSlots, lanes: HandedReactionLanes) -> Result<()> {
        self.log().adopt_slots(moved, slots, lanes).await
    }

    /// Adds the moved rows' automatic expiries to this shard's own database's index (SHARD-v2 R69).
    async fn adopt_expiries(&self, moved: &crate::MovedPlaces, expiries: crate::HandedExpiries) -> Result<()> {
        self.log().adopt_expiries(moved, expiries).await
    }

    /// Joins a giver's reaction enrollments into this shard's own custody root (SHARD-v2 R73).
    async fn adopt_reaction_enrollments(&self, enrollments: Vec<rtdb_fold_persisted::row_deadlines::enrollments::ReactionEnrollment>) -> Result<()> {
        self.log().adopt_reaction_enrollments(enrollments).await
    }

    async fn reaction_enrollments(&self) -> Result<Vec<rtdb_fold_persisted::row_deadlines::enrollments::ReactionEnrollment>> { self.log().reaction_enrollments().await }

    async fn moved_reaction_lanes(&self, moved: &crate::MovedPlaces) -> Result<HandedReactionLanes> {
        self.log().moved_reaction_lanes(&|address| moved.touches_reaction(address)).await
    }

    async fn moved_slots(&self, moved: &crate::MovedPlaces) -> Result<crate::DeadlineSlots> { self.log().moved_slots(moved).await }

    /// This shard's own custody root's basis for an exact restore (SHARD-v2 R73 at N > 1, R60 §4).
    async fn reaction_restore_basis(&self, cut: Version) -> Result<Option<rtdb_fold_persisted::row_deadlines::ReactionBasis>> {
        self.log().reaction_restore_basis(cut).await
    }

    async fn restore_row_deadlines(&self, restore: &crate::RowRestore<'_>) -> Result<()> {
        self.log().restore_row_deadlines(restore).await
    }

    /// Rewinds this shard's own custody root to its exact checkpoint at `cut` (SHARD-v2 R73 at N > 1, R60 §4).
    async fn restore_reactions(&self, cut: Version, cap: Timestamp, marker: Version, shard: ShardId) -> Result<()> {
        self.log().restore_reactions(cut, cap, marker, shard).await
    }

    async fn grant_erase_xact(&self, ask: crate::EraseXactAsk) -> Result<crate::EraseGrant> {
        loop {
            self.deliver().await?;
            let home = self.home();
            let mut request = ask.clone();
            request.xact.vector_seen = locked(&self.grant_vector).seen(ask.xact.home_epoch);
            if let Some(mut reply) = self.keyed(|key| home.grant_erase_xact(key, request)).await? {
                self.receive_grant(&home, reply.granted_mut())?;
                self.note_undecided(reply.granted_mut());
                return Ok(reply);
            }
        }
    }

    async fn ask_erase_turn(&self, ask: crate::AskEraseTurn) -> Result<crate::EraseTurnAnswer> {
        // This call takes no version and owns no range in the ordered grant chain.
        let id = self.calls.fetch_add(1, Ordering::Relaxed) + 1;
        self.home().ask_erase_turn(CallKey { id, after: 0 }, ask).await
    }

    async fn await_erase_turn(&self, ask: crate::AwaitEraseTurn) -> Result<crate::EraseTurnAnswer> {
        self.home().await_erase_turn(ask).await
    }

    async fn withdraw_erase_turn(&self, ask: crate::AwaitEraseTurn) -> Result<()> {
        self.home().withdraw_erase_turn(ask).await
    }

    async fn grant_xact(&self, ask: XactAsk) -> Result<Granted> {
        loop {
            self.deliver().await?;
            let home = self.home();
            let vector_seen = locked(&self.grant_vector).seen(ask.home_epoch);
            let request = XactAsk { vector_seen, ..ask.clone() };
            if let Some(mut granted) = self.keyed(|key| home.grant_xact(key, request)).await? {
                self.receive_grant(&home, &mut granted)?;
                self.note_undecided(&granted);
                return Ok(granted);
            }
        }
    }

    async fn xact_ready(&self, v: Version) -> Result<()> {
        self.delivering(|home| async move { home.xact_ready(v).await }).await
    }

    async fn xact_end(&self, v: Version) -> Result<XactEnd> {
        self.delivering(|home| async move { home.xact_end(v).await }).await
    }

    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.home().completeness(shard, through).await }

    async fn completeness_at_head(&self, shard: ShardId, through: Version, durable: Version) -> Result<bool> {
        if locked(&self.grant_vector).proves(shard, through, durable) {
            return Ok(true);
        }
        self.home().completeness(shard, through).await
    }

    async fn mark(&self, through: Version, principal: Option<[u8; 32]>) -> Result<Version> { self.home().mark(through, principal).await }

    async fn register(&self, held: Option<u64>) -> Result<Registration> { self.home().register(held).await }

    async fn take_read_lease(&self, shards: BTreeSet<ShardId>, at: Version) -> Result<crate::ReadLeaseGrant> {
        self.home().take_read_lease(shards, at).await
    }

    async fn renew_read_lease(&self, id: u64) -> Result<crate::ReadLeaseGrant> { self.home().renew_read_lease(id).await }

    async fn release_read_lease(&self, id: u64) -> Result<()> { self.home().release_read_lease(id).await }

    async fn certify_cut(&self) -> Result<Version> { self.home().certify_cut().await }
}

/// Records that `referrer`'s catalog, a split receiver's own database, or home's for `None`, is about to name the files of
/// `giver` (SHARD-v2 R60 P1 §6), before the `Place` that makes it so: the reference from the referrer to the giver's own
/// database. Nothing where the giver's stream lives in home's log: home's own collection reaches every image its root of roots
/// lists (SHARD-v2 §2), so a reference to home is never consulted, and a database never placed writes none.
pub(crate) async fn refer_to_giver(home: &Home, databases: &dyn ShardDatabases, giver: ShardId, referrer: Option<Uuid>) -> Result<()> {
    let Some(own) = home.placement().stream_of(giver) else { return Ok(()) };
    if referrer == Some(own.database()) {
        return Ok(());
    }
    databases.reference(referrer, own.database()).await
}

/// Home's side of the birth of `shard`'s database, the receiver of a split (SHARD-v1 §9 split step 1, SHARD-v2 §2):
/// `Prepare`, the database created born empty, a version lease (V7), and `Stream`. Answers its port.
pub(crate) async fn stream_to_own(
    home: &Arc<Home>, shard: ShardId, databases: Arc<dyn ShardDatabases>, database: Uuid,
    arm: Option<&crate::multi::home::PlacementArm>,
) -> Result<OwnLogPort> {
    use rtdb_format::log_record::{Record, shard::ShardRecord};
    if shard == ShardId::HOME {
        return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "Home's stream is its own database's log"));
    }
    if home.placement().stream_of(shard).is_some() {
        return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "The shard's stream already lives in its own database"));
    }
    home.begin_global(Record::Shard(ShardRecord::Prepare { shard, database }))?.commit().await?;
    let log = databases.create(database).await?;
    home.ensure_lease().await?;
    change_stream(home, shard, database, arm).await?;
    Ok(OwnLogPort::new(shard, Arc::clone(home), databases, database, log))
}

/// Fails over `shard`, whose stream lives in its own database and whose writer on `failed` died (SHARD-v1 §9, stage
/// 2): the shard's Logkeeper failover takes its database over, which fences the dead writer's seat, and the new
/// writer registers its epoch with the sequencer: home's fence bumps it (V9), installs the end of every slot the shard
/// coordinated from its own log (§6.6), and the successor reopens through the port answered here.
pub async fn fail_over_own(
    home: &Arc<Home>, databases: Arc<dyn ShardDatabases>, database: uuid::Uuid, shard: ShardId, failed_epoch: u64,
    nodes: &[String], failed: &str,
) -> Result<(FailedOver, OwnLogPort)> {
    let owned = home.placement().stream_of(shard).map(|own| own.database());
    if owned != Some(database) {
        return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "The shard's stream does not live in that database"));
    }
    let barred = home.bar_owner_epoch(shard, failed_epoch).await?;
    if barred != database {
        return Err(Anomaly::from_code(rtdb_log::errors::WRITER_FENCED, "The fenced shard has moved to another database"));
    }
    let log = databases.take_over(database).await?;
    let floor = home.lost_floor(shard);
    let port = OwnLogPort::new(shard, Arc::clone(home), databases, database, Arc::clone(&log));
    let epoch = home.fence(shard, failed_epoch, None).await?;
    // The head CAS that installed the successor completed: it registers this home's epoch before it accepts a grant
    // (SHARD-v2 §7), and is owed the beacon its dead seat never appended.
    home.successor_registered(shard)?;
    // The dead writer never reopens: what it lost is resolved by the takeover and the fence (V9), read back from the
    // log whose end they fixed.
    if let Some(floor) = floor {
        let read = log.stream_end(shard, floor).await?;
        home.resolve_lost_own(shard, &read, None);
    }
    Ok((FailedOver { shard, epoch, node: successor_node(database, shard, epoch, nodes, failed).cloned() }, port))
}

/// The giver frames `frames` as stage 2's copied adopted tail ([`rtdb_tx::log_entry::copied_frame`]): a giver's own
/// log is not the receiver's, so the receiver's `Adopted` carries them rather than referencing them.
pub fn copied(frames: &[CommittedFrame]) -> Result<rtdb_format::log_record::shard::AdoptedTail> {
    frames.iter().map(|frame| rtdb_tx::log_entry::copied_frame(frame.version, &frame.record, &frame.sections)).collect::<Result<Vec<_>>>()
        .map(rtdb_format::log_record::shard::AdoptedTail::Copied)
}

/// [`copied`], refused [`SHARD_TAIL_OVER_U`] past `unpublished`, the giver's `U` (SHARD-v1 §8 merge step 2: in stage 2
/// the receiver copies at most `U`). Each own log keeps a shard whose own frames above its root exceed `U` flushing
/// (SHARD-v2 §2), so a giver that flushed before the handoff holds
/// a tail under `U`; one that did not flushes, and the handoff is tried again.
pub fn copied_within(frames: &[CommittedFrame], unpublished: u64) -> Result<rtdb_format::log_record::shard::AdoptedTail> {
    let tail = copied(frames)?;
    let rtdb_format::log_record::shard::AdoptedTail::Copied(copies) = &tail else { return Ok(tail) };
    let bytes: u64 = copies.iter().map(|copy| copy.len() as u64).sum();
    if bytes > unpublished {
        return Err(Anomaly::from_code(crate::errors::SHARD_TAIL_OVER_U, format!(
            "The copied tail holds {bytes} bytes, past the giver's {unpublished}; flush the giver and hand off again")));
    }
    Ok(tail)
}

/// The receiving side of a split (SHARD-v1 §9 steps 2 and 5, SHARD-v2 §2): once the giver is complete through the
/// `Place`, `receiver`, whose port appends to its own log, takes over the giver's frames above `frontier` through the
/// `Place`, read from `giver_log`, the log the giver's stream lives in (its own database's, or home's where home gives),
/// with home's global records over the same versions read from `home_log`, and appends `Adopted` to its own log
/// carrying them copied, at most `unpublished` bytes of them ([`copied_within`]): the receiver's log is not the
/// giver's, so no reference into it would read. Idempotent, keyed by the `Place`'s version.
/// The receiver keeps every named history hold of the database, home's set, before its `Adopted` (R76).
pub async fn adopt_own(
    home: &Home, home_log: &dyn StreamTail, giver_log: &dyn HomeLog, giver_head: &HeadState, handoff: &crate::Handoff,
    receiver: &mut ShardWriter, frontier: Version, unpublished: u64, flush: Option<&dyn ShardFlush>,
) -> Result<Option<Bound>> {
    if receiver.shard() != handoff.receiver {
        return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "Only the shard a Place gave places to adopts its tail"));
    }
    if receiver.adopted(handoff.place) {
        return Ok(None);
    }
    adopt_tail(home.complete_through(handoff.giver, handoff.place), home_log, giver_log, giver_head, handoff, receiver, frontier, unpublished, flush, &home.named_floors()).await
}

/// [`adopt_own`] once the giver's completeness through the `Place` is known: in process from home's ledger, or, for a
/// receiver on another machine, from home's answer ([`crate::multi::remote::topology::adopt_over`]).
pub(crate) async fn adopt_tail(
    complete: bool, home_log: &dyn StreamTail, giver_log: &dyn HomeLog, giver_head: &HeadState, handoff: &crate::Handoff,
    receiver: &mut ShardWriter, frontier: Version, unpublished: u64, flush: Option<&dyn ShardFlush>,
    floors: &crate::NamedFloors,
) -> Result<Option<Bound>> {
    let (tail, carried) = stage_adoption(complete, home_log, giver_log, giver_head, handoff, receiver, frontier, unpublished, floors).await?;
    // The carries and the text statistics epochs the handoff folded in are published before the `Adopted` a replay would
    // otherwise find without them, whoever owns the receiver's flush (SHARD-v2 ix-guard, R28, ix-stats, R27).
    receiver.publish_carries(flush, carried).await?;
    receiver.append_adopted(handoff.place, handoff.giver, None, tail).await
}

/// Everything of an adoption before the receiver's `Adopted` (SHARD-v1 §9 step 2, SHARD-v2 R12, R28): the giver's tail
/// applied, its deadline slots and its kept-total carries folded in. Answers the copied tail the `Adopted` carries, and
/// whether the moved places hold carries. The caller that owns the receiver's flush publishes the receiver's root, listed
/// in the root of roots, before it appends `Adopted` ([`ShardWriter::publish_carries`], `Sharded::split`): an `Adopted` a
/// replay finds is then one whose carries it finds too, since nothing a replay rebuilds holds the giver's head.
pub(crate) async fn stage_adoption(
    complete: bool, home_log: &dyn StreamTail, giver_log: &dyn HomeLog, giver_head: &HeadState, handoff: &crate::Handoff,
    receiver: &mut ShardWriter, frontier: Version, unpublished: u64, floors: &crate::NamedFloors,
) -> Result<(rtdb_format::log_record::shard::AdoptedTail, bool)> {
    if !complete {
        return Err(Anomaly::from_code(crate::errors::GIVER_INCOMPLETE,
            "The giver holds a version below the Place it has not written; adopt once it is complete"));
    }
    let frames = own_tail(giver_log, handoff.giver, frontier, handoff.place).await?;
    let tail = copied_within(&frames, unpublished)?;
    let carried = stage_received(home_log, Some(giver_log), giver_head, handoff, receiver, frontier, &frames, floors).await?;
    Ok((tail, carried))
}

/// [`adopt_tail`] for a `Place` whose giver was declared lost after it and before the receiver adopted it (SHARD-v2 R60 L8,
/// [`giver_lost`]): the receiver's base is the giver's durable root, `frontier` its frontier, and there is no tail. Home's global
/// records through the `Place` are applied over the base, the named history holds kept, the giver's carries read from `giver_head`,
/// its durable head, and the `Adopted` carries [`AdoptedTail::Lost`](rtdb_format::log_record::shard::AdoptedTail::Lost).
///
/// No completeness is asked: the giver's every version above its durable root lies above the loss's cut, undone by it, and the
/// succession discharged every grant of the giver's old epoch (V5′ "fenced past"). The moved places' deadline slots lived in the
/// lost log: the restore that ends the loss reconciles every owner's deadlines over its own places at the cut (R60 §3, S2), so none
/// is carried here.
pub(crate) async fn adopt_lost_tail(
    home_log: &dyn StreamTail, giver_head: &HeadState, handoff: &crate::Handoff, receiver: &mut ShardWriter, frontier: Version,
    flush: Option<&dyn ShardFlush>, floors: &crate::NamedFloors,
) -> Result<Option<Bound>> {
    if receiver.shard() == ShardId::HOME || receiver.shard() != handoff.receiver {
        return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "Only a split receiver adopts a lost tail"));
    }
    if receiver.adopted(handoff.place) {
        return Ok(None);
    }
    let carried = stage_lost_adoption(home_log, giver_head, handoff, receiver, frontier, floors).await?;
    receiver.publish_carries(flush, carried).await?;
    receiver.append_adopted(handoff.place, handoff.giver, None, rtdb_format::log_record::shard::AdoptedTail::Lost).await
}

/// Everything of a lost-tail adoption before the receiver makes it durable (SHARD-v2 R60 L8): [`stage_received`] with no tail and
/// no giver log. Answers whether the moved places hold carries.
pub(crate) async fn stage_lost_adoption(
    home_log: &dyn StreamTail, giver_head: &HeadState, handoff: &crate::Handoff, receiver: &mut ShardWriter, frontier: Version,
    floors: &crate::NamedFloors,
) -> Result<bool> {
    stage_received(home_log, None, giver_head, handoff, receiver, frontier, &[], floors).await
}

/// Whether the giver of `handoff` was declared lost after its `Place` (SHARD-v2 R60 L8): the database that held the giver's stream
/// at the `Place` is neither its current one nor one a merge gave back, so a `ShardSuccession` above the `Place` moved the stream
/// to the giver's successor, and nothing of the lost database above its durable root is read. Home is never a lost owner.
pub(crate) fn giver_lost(placement: &rtdb_fold_persisted::history::ShardPlacement, handoff: &crate::Handoff) -> bool {
    let place = handoff.place.0;
    handoff.giver != ShardId::HOME
        && placement.stream_of(handoff.giver).is_some_and(|stream| stream.since >= place)
        && !placement.merged_streams().any(|(_, merged)| merged.shard() == handoff.giver && merged.held_at(place))
}

/// The receiver's side of an adoption after the giver's tail is read (SHARD-v1 §9 step 2, SHARD-v2 R12, R28): `frames`, the tail,
/// applied over home's global records through the `Place`, the named history holds kept, the giver's deadline slots moved from
/// `giver_log` where it is readable, and its kept-total carries and staged parts read from `giver_head`. Answers whether the moved
/// places hold carries.
#[allow(clippy::too_many_arguments)]
async fn stage_received(
    home_log: &dyn StreamTail, giver_log: Option<&dyn HomeLog>, giver_head: &HeadState, handoff: &crate::Handoff,
    receiver: &mut ShardWriter, frontier: Version, frames: &[CommittedFrame], floors: &crate::NamedFloors,
) -> Result<bool> {
    let applied = receiver.applied_through();
    let unapplied: Vec<CommittedFrame> = frames.iter().filter(|frame| frame.version > applied).cloned().collect();
    let globals = if handoff.giver == ShardId::HOME {
        // Home's own tail holds its global records.
        Vec::new()
    } else {
        crate::multi::topology::global_records(home_log, frontier.max(applied), handoff.place).await?
    };
    receiver.apply_tail(&unapplied, globals, handoff.place, &handoff.places).await?;
    receiver.zero_census_moments()?;
    // The database's named history holds (R76): the receiver keeps each as a durable floor of its own before its `Adopted`, so the moved
    // places' history a hold names is never held by no owner, however the giver is trimmed or retired after.
    receiver.take_named_floors(floors).await?;
    // The moved places' deadline slots arrive with the places, before the `Adopted` that makes the receiver their owner
    // (SHARD-v2 R12, V8). A lost giver's slots went with its log: the loss's restore reconciles them (R60 L8, S2).
    if let Some(giver_log) = giver_log {
        receiver.carry_slots(giver_log, handoff.place, &handoff.places).await?;
    }
    // So do its kept-total carries, read from the giver's head, root and tail, never from the tail alone: an erase the
    // giver's log was trimmed past leaves no frame to replay (SHARD-v2 ix-guard, R28).
    let cover = receiver.carry_split_edep_cover(giver_head, handoff.place)?;
    let carried = receiver.carry_kept_totals(giver_head, handoff.place, &handoff.places)?;
    let clearance = receiver.restore_received_clearance(handoff.place).await?;
    // And its staged publication parts, by cell span, authenticated against the giver's sealed staging root (SHARD-v2 R37, R57 §7).
    let staged = receiver.carry_staged_parts(giver_head, handoff.place, &handoff.places).await?;
    Ok(cover || carried || clearance || staged)
}

/// `shard`'s committed frames in `(after, through]`, read from `log`, the log its stream lives in: its own database's,
/// or home's for home (SHARD-v2 §2: no log holds another shard's stream).
pub async fn own_tail(log: &dyn HomeLog, shard: ShardId, after: Version, through: Version) -> Result<Vec<CommittedFrame>> {
    Ok(log.stream_end(shard, after).await?.into_iter().filter(|frame| frame.version <= through).collect())
}

/// Merges `giver`, a shard whose stream lives in its own database, into home (SHARD-v1 §8, SHARD-v2 §2, R60 P1 §3): home
/// appends `Place{R_B -> H}`; once the giver is complete through it, home's writer takes over the giver's tail above its
/// root, read from the giver's own log, as a copied `Adopted` naming that root, and composes the giver's files into its
/// catalog at the `Adopted` with no copy of them; the giver ends and home appends `Stream{shard -> nil}`. The giver's database
/// is retired, undisposed and seatable: the retired-database pass disposes of it (TERM-v1) once P2′ holds (SHARD-v2 R60 P1 §4).
///
/// The giver's root `giver_root` is the one home's root of roots lists, at a frontier at or above the giver's last adopted
/// `Place` (M0); a merge without one is refused [`MERGE_GIVER_UNROOTED`](crate::errors::MERGE_GIVER_UNROOTED) before its
/// `Place`, with nothing durable, and the giver flushes and home publishes before it is asked again.
///
/// The giver flushes first where its tail is long: a copied tail carries at most `unpublished` bytes, `U`, past which it
/// is refused [`SHARD_TAIL_OVER_U`] before anything is adopted, and a tail transaction at or below home's head is refused [`SHARD_TAIL_BELOW_HEAD`](crate::SHARD_TAIL_BELOW_HEAD).
pub async fn merge_own_into_home(
    home: &Arc<Home>, port: &OwnLogPort, databases: &dyn ShardDatabases, giver: ShardWriter,
    home_writer: &mut ShardWriter, giver_root: Option<rtdb_fold_persisted::catalog::ShardRoot>, unpublished: u64,
    flush: Option<&dyn ShardFlush>,
) -> Result<Merged> {
    let places = home.placement().ranges_of(giver.shard()).iter().map(crate::multi::topology::place_range).collect();
    let arm = home.request_placement(ShardId::HOME, places).admit().await?;
    merge_own_armed(home, port, databases, giver, home_writer, giver_root, unpublished, flush, &arm).await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn merge_own_armed(
    home: &Arc<Home>, port: &OwnLogPort, databases: &dyn ShardDatabases, mut giver: ShardWriter,
    home_writer: &mut ShardWriter, giver_root: Option<ShardRoot>, unpublished: u64,
    flush: Option<&dyn ShardFlush>, arm: &crate::multi::home::PlacementArm,
) -> Result<Merged> {
    let shard = giver.shard();
    let own = home.placement().stream_of(shard)
        .ok_or_else(|| Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "The giver's stream lives in home's log"))?;
    if own.database() != port.database() || home_writer.shard() != ShardId::HOME {
        return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "A merge moves a shard's own stream into home's"));
    }
    let giver_root = merge_root(home, shard, giver_root.as_ref())?.clone();
    // Home's catalog composes the giver's files at the `Adopted`: its reference to the giver's database stands first (R60 P1 §6).
    refer_to_giver(home, databases, shard, None).await?;
    let places = arm.places().to_vec();
    if places.is_empty() || home.placement().ranges_of(shard).iter().map(crate::multi::topology::place_range).ne(places.iter().cloned()) {
        return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "A merge moves the giver's current places"));
    }
    giver.catch_up().await?;
    let epoch = home.home_epoch().0;
    let place = arm.place(epoch, None).await?.through;
    giver.catch_up().await?;
    home_writer.catch_up().await?;
    let handoff = crate::Handoff { giver: shard, receiver: ShardId::HOME, places, epoch, place };
    finish_merge_own(home, port, giver, home_writer, giver_root, unpublished, handoff, flush, Some(arm)).await
}

/// The giver's root a merge of `shard` composes from (SHARD-v2 R60 P1 §3, M0): `listed`, the root home's root of roots
/// lists for it, at a frontier at or above the giver's last adopted `Place`, so the root answers every cell the giver
/// holds from that `Place` up to its frontier. Refused [`MERGE_GIVER_UNROOTED`](crate::errors::MERGE_GIVER_UNROOTED)
/// (Busy) otherwise, before anything of the merge is durable: the giver flushes, home publishes, and the merge is asked again.
pub(crate) fn merge_root<'a>(home: &Home, shard: ShardId, listed: Option<&'a ShardRoot>) -> Result<&'a ShardRoot> {
    let last_place = home.placement().adopted_places(shard).max().unwrap_or(0);
    match listed {
        Some(root) if root.frontier.0 >= last_place => Ok(root),
        _ => Err(Anomaly::from_code(crate::errors::MERGE_GIVER_UNROOTED, format!(
            "Shard {} cannot merge into home before home's root of roots lists a root of it at or above its last adopted Place \
             (version {last_place}): flush it, publish the root of roots, and merge again",
            shard.0,
        ))),
    }
}

/// The merge's steps after the `Place` (SHARD-v1 §8 steps 2 to 5, SHARD-v2 §2), each skipped once durably done: the tail is
/// adopted unless home's writer holds the `Adopted` keyed by the `Place`; the giver's files are re-admitted unless home's
/// catalog holds them, whether or not this call adopted (a crash between the two is finished by the repeat); the giver's
/// root leaves the root of roots and `Stream{giver -> nil}` is appended. The giver's database is not disposed of here: it answers the
/// moved cells below the `Place`, so it is retained until P2′ holds, and the retired-database pass disposes of it then
/// ([`crate::Sharded::collect_own_databases`], SHARD-v2 R60 P1 §4). Home's checkpoint covering the `Stream` is one of P2′'s
/// conditions, so the carries the giver handed home are durable in home's root before it goes.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn finish_merge_own(
    home: &Arc<Home>, port: &OwnLogPort, mut giver: ShardWriter, home_writer: &mut ShardWriter,
    giver_root: ShardRoot, unpublished: u64, handoff: crate::Handoff,
    flush: Option<&dyn ShardFlush>, arm: Option<&crate::multi::home::PlacementArm>,
) -> Result<Merged> {
    let shard = giver.shard();
    if !home.complete_through(shard, handoff.place) {
        return Err(Anomaly::from_code(crate::errors::GIVER_INCOMPLETE,
            "The giver holds a version below the Place it has not written; merge once it is complete"));
    }
    giver.catch_up().await?;
    let merge = MergeRoot { root: &giver_root, census: giver.head() };
    let adopted = if home_writer.adopted(handoff.place) {
        // A composition refused after the `Adopted` was durable is owed, and folds now (R60 P1 §3).
        home_writer.compose_owed(handoff.place, &merge).await?;
        None
    } else {
        // The tail is the giver's frames above the root the `Adopted` names, so the root and the tail answer every
        // version of the moved cells once (R60 P1 §3).
        let frames = own_tail(port.log().as_ref(), shard, giver_root.frontier, handoff.place).await?;
        let tail = copied_within(&frames, unpublished)?;
        home_writer.note_census_before(handoff.place);
        home_writer.apply_tail(&frames, Vec::new(), handoff.place, &handoff.places).await?;
        // The giver's deadline slots come back with its places, before home adopts them (SHARD-v2 R12, V8).
        home_writer.carry_slots(port.log().as_ref(), handoff.place, &handoff.places).await?;
        let carried = home_writer.carry_kept_totals(giver.head(), handoff.place, &handoff.places)?;
        let carried = home_writer.carry_staged_parts(giver.head(), handoff.place, &handoff.places).await? || carried;
        // The carries reach home's root, published, before the `Adopted` that a replay would otherwise find without them.
        home_writer.publish_carries(flush, carried).await?;
        // The `Adopted` composes the giver's root into home's catalog as it folds (R60 P1 §3), before anything ends the giver.
        if home.restoring_cut().is_some() {
            let rtdb_format::log_record::shard::AdoptedTail::Copied(copied) = tail else {
                return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "A merge through a loss successor carries a copied tail"));
            };
            Some(home_writer.append_lost_merge_adopted(home, handoff.place, shard, &merge, copied).await?)
        } else {
            home_writer.append_merge_adopted(handoff.place, shard, &merge, tail).await?
        }
    };
    if !home_writer.composed(handoff.place) {
        return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID,
            "The giver is ended only once home's catalog composed the merge its Adopted names"));
    }
    if home.restoring_cut().is_none() {
        home_writer.fold_merged_blocks(handoff.place, shard).await?;
    }
    let ended = retire(giver, home_writer)?;
    change_stream(home, shard, uuid::Uuid::nil(), arm).await?;
    Ok(Merged { handoff, adopted, ended })
}

pub(crate) async fn change_stream(
    home: &Arc<Home>, shard: ShardId, database: Uuid, arm: Option<&crate::multi::home::PlacementArm>,
) -> Result<crate::Bound> {
    match arm {
        Some(arm) => arm.change_stream(shard, database).await,
        None => home.change_stream(shard, database).await,
    }
}

/// Disposes of every database home prepared and never named in a `Stream` (SHARD-v1 §9 split step 1): a home that
/// crashed between `Prepare` and `Stream` left it, and a new home disposes of it once it resumed. A database never
/// created, or disposed of already, is skipped. Answers the databases disposed of.
pub async fn dispose_prepared(home: &Home, databases: &dyn ShardDatabases) -> Result<Vec<uuid::Uuid>> {
    let placement = home.placement();
    let named: std::collections::BTreeSet<uuid::Uuid> = placement.own_streams().map(|(_, own)| own.database()).collect();
    let mut disposed = Vec::new();
    for (_, prepared) in placement.prepared() {
        let database = prepared.database();
        if named.contains(&database) {
            continue;
        }
        match databases.dispose(database).await {
            Ok(()) => disposed.push(database),
            Err(error) if crate::is_database_gone(&error) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(disposed)
}

/// Shard databases in memory, for tests and the simulator: each a [`MemoryHomeLog`] whose seats a takeover fences.
#[derive(Default)]
pub struct MemoryShardDatabases {
    databases: Mutex<BTreeMap<Uuid, Arc<MemoryShardDatabase>>>,
    /// Each reference between databases recorded, in order: its referrer (`None` for home's database) and its owner.
    references: Mutex<Vec<(Option<Uuid>, Uuid)>>,
    /// The one memory store every database's held answers lie in, each under its own prefix.
    held: std::sync::OnceLock<Arc<rtdb_unit_store::unit_store::UnitStore>>,
    #[cfg(test)]
    census_fence: Option<Arc<dyn Fn() -> Option<Timestamp> + Send + Sync>>,
}

struct MemoryShardDatabase {
    log: MemoryHomeLog,
    /// The seat that may append: every earlier seat is fenced.
    seat: tokio::sync::Mutex<u64>,
    end: Mutex<Option<MemoryOwnerEnd>>,
    /// The position strictly below which the database's own log is collected, and whether its erasure finished.
    collected: Mutex<Lsn>,
    retained_floor: Mutex<Version>,
    erased: Mutex<bool>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MemoryOwnerEnd {
    Disposed,
    Lost { successor: Uuid },
}

impl MemoryShardDatabase {
    fn ended(&self) -> bool { locked(&self.end).is_some() }
}

fn memory_owner_ended() -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::DATABASE_ENDED, "The shard database has ended")
}

/// A writer's seat on a memory shard database.
struct MemorySeat {
    database: Arc<MemoryShardDatabase>,
    seat: u64,
    /// The position of this segment's first append and the owner home registered it under (R79 §3.2).
    base: Lsn,
    registered: tokio::sync::Mutex<Option<(ShardId, u64)>>,
}

impl MemoryShardDatabases {
    pub fn new() -> Self { Self::default() }

    #[cfg(test)]
    pub(crate) fn with_census_fence(self, census_fence: Arc<dyn Fn() -> Option<Timestamp> + Send + Sync>) -> Self {
        Self { census_fence: Some(census_fence), ..self }
    }

    /// Every frame `database` holds, at its log position; `None` for a database never created.
    pub fn frames(&self, database: Uuid) -> Option<Vec<(Lsn, LoggedFrame)>> {
        self.database(database).ok().map(|database| database.log.frames())
    }

    /// The reaction enrollments `database`'s custody root holds now (SHARD-v2 R73); empty for a database never created.
    pub fn reaction_enrollments(&self, database: Uuid) -> Vec<rtdb_fold_persisted::row_deadlines::enrollments::ReactionEnrollment> {
        self.database(database).map(|database| database.log.reaction_enrollment_set()).unwrap_or_default()
    }

    /// The reaction custody slots `database` holds now (SHARD-v2 R73); empty for a database never created.
    pub fn reaction_slots(&self, database: Uuid) -> crate::multi::topology::handoff::DeadlineSlots {
        self.database(database).map(|database| database.log.reaction_slots()).unwrap_or_default()
    }

    /// The event of the pending firing `database`'s custody slot of the cursor of `interest` at `place` holds now (SHARD-v2
    /// R73), as a pool read of its index answers it; `None` for a database never created.
    pub fn custody_firing(&self, database: Uuid, interest: Uuid, place: &[u8]) -> Option<Uuid> {
        self.database(database).ok().and_then(|database| database.log.custody_firing_here(interest, place))
    }

    /// A reader of `database`'s log, as a follower opens one: it reads the stream back, and appends nothing.
    pub fn reader(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> {
        let database = self.database(database)?;
        // A disposed database has ended: it has no log to read, as a Logkeeper database that ended has none.
        if database.ended() {
            return Err(Anomaly::from_code(rtdb_log::errors::DATABASE_ENDED, "The shard's database has ended"));
        }
        Ok(Arc::new(MemorySeat { database, seat: 0, base: Lsn(0), registered: tokio::sync::Mutex::new(None) }))
    }

    /// Records that every copy of `database`'s own log strictly below `position` is collected, as a collection pass over a
    /// Logkeeper database certifies it. Monotone.
    pub fn collect_below(&self, database: Uuid, position: Lsn) {
        if let Ok(database) = self.database(database) {
            let mut collected = database.collected.lock().unwrap_or_else(|error| error.into_inner());
            *collected = (*collected).max(position);
        }
    }

    /// Records that the erasure of the disposed `database` finished: it reports [`OwnStorage::Gone`] from now on.
    pub fn erase(&self, database: Uuid) {
        if let Ok(database) = self.database(database) {
            *database.erased.lock().unwrap_or_else(|error| error.into_inner()) = true;
        }
    }

    /// Each reference between databases recorded, in order (SHARD-v2 R60 P1 §6): its referrer, `None` for home's database,
    /// and the giver's database it names.
    pub fn references(&self) -> Vec<(Option<Uuid>, Uuid)> {
        self.references.lock().unwrap_or_else(|error| error.into_inner()).clone()
    }

    /// Whether `database` exists and has not been disposed of.
    pub fn live(&self, database: Uuid) -> bool {
        self.database(database).is_ok_and(|database| !database.ended())
    }

    fn database(&self, database: Uuid) -> Result<Arc<MemoryShardDatabase>> {
        self.databases.lock().unwrap_or_else(|error| error.into_inner()).get(&database).cloned()
            .ok_or_else(|| segment_log_error(SegmentLogError::NotFound))
    }
}

#[async_trait::async_trait]
impl ShardDatabases for MemoryShardDatabases {
    async fn create(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> {
        let mut databases = self.databases.lock().unwrap_or_else(|error| error.into_inner());
        if databases.contains_key(&database) {
            return Err(Anomaly::from_code(rtdb_log::errors::DATABASE_EXISTS,
                "A shard database is created once"));
        }
        let log = MemoryHomeLog::starting_at(Lsn(1));
        #[cfg(test)]
        let log = match &self.census_fence {
            Some(fence) => log.with_census_fence(Arc::clone(fence)),
            None => log,
        };
        let created = Arc::new(MemoryShardDatabase {
            log, seat: tokio::sync::Mutex::new(1), end: Mutex::new(None),
            collected: Mutex::new(Lsn(0)), retained_floor: Mutex::new(Version(0)), erased: Mutex::new(false),
        });
        databases.insert(database, Arc::clone(&created));
        Ok(Arc::new(MemorySeat { database: created, seat: 1, base: Lsn(1), registered: tokio::sync::Mutex::new(None) }))
    }

    async fn take_over(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> {
        let database = self.database(database)?;
        let (seat, base) = {
            let mut seat = database.seat.lock().await;
            *seat += 1;
            (*seat, database.log.next())
        };
        Ok(Arc::new(MemorySeat { database, seat, base, registered: tokio::sync::Mutex::new(None) }))
    }

    async fn dispose(&self, database: Uuid) -> Result<()> {
        let database = self.database(database)?;
        let mut seat = database.seat.lock().await;
        let mut end = locked(&database.end);
        match *end {
            Some(MemoryOwnerEnd::Lost { .. }) => return Err(memory_owner_ended()),
            Some(MemoryOwnerEnd::Disposed) => return Ok(()),
            None => *end = Some(MemoryOwnerEnd::Disposed),
        }
        *seat += 1;
        Ok(())
    }

    async fn reader(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> { MemoryShardDatabases::reader(self, database) }

    async fn reference(&self, referrer: Option<Uuid>, owner: Uuid) -> Result<()> {
        self.references.lock().unwrap_or_else(|error| error.into_inner()).push((referrer, owner));
        Ok(())
    }

    async fn sealed_loss_successor(&self, database: Uuid) -> Result<Option<Uuid>> {
        let database = self.database(database)?;
        let end = *locked(&database.end);
        Ok(match end {
            Some(MemoryOwnerEnd::Lost { successor }) => Some(successor),
            Some(MemoryOwnerEnd::Disposed) | None => None,
        })
    }

    /// The successor is born, then the lost database ends as a sealed loss does: its seat is fenced and nothing appends again.
    async fn declare_lost(&self, lost: Uuid, successor: Uuid, _evidence: logkeeper_contract::LossEvidence) -> Result<()> {
        let database = self.database(lost)?;
        let mut seat = database.seat.lock().await;
        let sealed = MemoryOwnerEnd::Lost { successor };
        match *locked(&database.end) {
            Some(end) if end == sealed => return Ok(()),
            Some(_) => return Err(memory_owner_ended()),
            None => {}
        }
        match self.create(successor).await {
            Ok(_) => {}
            Err(error) if error.is(&Kind::Conflict(rtdb_value::error::ConflictKind::Conflict)) => {}
            Err(error) => return Err(error),
        }
        *locked(&database.end) = Some(sealed);
        *seat += 1;
        Ok(())
    }

    async fn storage(&self, database: Uuid) -> Result<OwnStorage> {
        let database = self.database(database)?;
        if *database.erased.lock().unwrap_or_else(|error| error.into_inner()) {
            return Ok(OwnStorage::Gone);
        }
        if database.ended() {
            return Err(Anomaly::from_code(rtdb_log::errors::DATABASE_ENDED, "The shard's database ended and its erasure has not finished"));
        }
        let collected = *database.collected.lock().unwrap_or_else(|error| error.into_inner());
        Ok(OwnStorage::Collected(collected))
    }

    /// Drops every frame of `database`'s log at or below the root's `through`.
    async fn trim(&self, database: Uuid, root: &ShardRoot, _home: &HeadState) -> Result<()> {
        let owner = self.database(database)?;
        let mut floor = locked(&owner.retained_floor);
        *floor = (*floor).max(root.frontier);
        owner.log.trim_through(Lsn(root.through.0));
        Ok(())
    }

    async fn retained_floor(&self, database: Uuid) -> Result<Version> {
        Ok(*locked(&self.database(database)?.retained_floor))
    }
}

impl crate::HeldParts for MemoryShardDatabases {
    fn held(&self, database: Uuid) -> Option<rtdb_unit_store::held_answers::HeldAnswers> {
        let store = self.held.get_or_init(|| Arc::new(rtdb_unit_store::memory::units()));
        Some(rtdb_unit_store::held_answers::HeldAnswers::new(Arc::clone(store), database))
    }
}

#[async_trait::async_trait]
impl HomeLog for MemorySeat {
    fn installed_epoch(&self) -> Option<WriterEpoch> { (self.seat != 0).then_some(WriterEpoch(self.seat)) }

    async fn confirm_lease_epoch(&self) -> Result<WriterEpoch> {
        if *self.database.seat.lock().await != self.seat || self.seat == 0 {
            return Err(segment_log_error(SegmentLogError::Fenced));
        }
        Ok(WriterEpoch(self.seat))
    }

    fn next(&self) -> Lsn { self.database.log.next() }

    /// A memory seat is one segment, named by its database and seat number, based where its first append lands; a fenced seat
    /// registers nothing (its "CAS" lost).
    async fn register_owner(&self, registrar: Arc<dyn rtdb_log::seat::SegmentRegistrar>, shard: ShardId, epoch: u64) -> Result<()> {
        let mut registered = self.registered.lock().await;
        if *self.database.seat.lock().await != self.seat {
            return Err(segment_log_error(SegmentLogError::Fenced));
        }
        if *registered == Some((shard, epoch)) {
            return Ok(());
        }
        let mut segment = [0; 16];
        segment[8..].copy_from_slice(&self.seat.to_be_bytes());
        let entry = rtdb_history::mark_fold::SegmentEntry {
            shard: shard.0, epoch, base_lsn: self.base.0, segment,
            genesis_digest: rtdb_history::mark_fold::segment_genesis_digest(&segment),
        };
        registrar.register(entry).await?;
        let current = self.database.seat.lock().await;
        if *current != self.seat {
            return Err(segment_log_error(SegmentLogError::Fenced));
        }
        *registered = Some((shard, epoch));
        Ok(())
    }

    fn witnessed_lower(&self) -> Timestamp { self.database.log.witnessed_lower() }

    async fn census_fence(&self) -> Result<Option<Timestamp>> { self.database.log.census_fence().await }

    /// Appends through this seat, or refuses `rtdb/writer-fenced`, appending nothing, once a later seat took over or the
    /// database was disposed of, or if home has not registered this segment for the appended owner.
    async fn append(&self, frames: Vec<LoggedFrame>) -> Result<HomeAppended> {
        let registered = self.registered.lock().await;
        let current = self.database.seat.lock().await;
        if self.database.ended() {
            return Err(segment_log_error(SegmentLogError::Ended { size: Lsn(0), split: false }));
        }
        if *current != self.seat || frames.iter().any(|frame| match frame.coordinates.stream {
            rtdb_history::frame_header::FrameStream::Shard { shard, epoch, .. } => *registered != Some((ShardId(shard.get()), epoch)),
            rtdb_history::frame_header::FrameStream::Home | rtdb_history::frame_header::FrameStream::Control => true,
        }) {
            return Err(segment_log_error(SegmentLogError::Fenced));
        }
        self.database.log.append(frames).await
    }

    async fn stream_end(&self, shard: ShardId, after: Version) -> Result<Vec<CommittedFrame>> {
        StreamTail::tail(&self.database.log, shard, after, Version(u64::MAX)).await
    }

    async fn frame_stamp(&self, shard: ShardId, version: Version) -> Result<Option<crate::FrameStamp>> {
        self.database.log.frame_stamp(shard, version).await
    }

    async fn moved_reaction_lanes(
        &self, touches: &(dyn for<'address> Fn(&'address rtdb_typed::submit::reaction::ReactionAddress) -> bool + Sync),
    ) -> Result<HandedReactionLanes> {
        self.database.log.moved_reaction_lanes(touches).await
    }

    async fn moved_slots(&self, moved: &crate::MovedPlaces) -> Result<crate::DeadlineSlots> {
        self.database.log.moved_slots(moved).await
    }

    async fn moved_expiries(&self, moved: &crate::MovedPlaces) -> Result<crate::HandedExpiries> {
        self.database.log.moved_expiries(moved).await
    }

    async fn fired_automatic_expiries(&self, through: Timestamp, limit: std::num::NonZeroUsize, after: Option<&rtdb_fold_persisted::row_deadlines::ExpiryDeadline>) -> Result<Vec<rtdb_fold_persisted::row_deadlines::ExpiryDeadline>> {
        self.database.log.fired_automatic_expiries(through, limit, after).await
    }

    async fn next_automatic_expiry(&self) -> Result<Option<Timestamp>> { self.database.log.next_automatic_expiry().await }

    /// Publishes through this seat, or refuses `rtdb/writer-fenced`, as an append does.
    async fn stage_erased_reactions(&self, shard: ShardId, erased: Vec<rtdb_writer::writer::row_deadlines::ErasedReactions>) -> Result<()> {
        if self.database.ended() {
            return Err(segment_log_error(SegmentLogError::Ended { size: Lsn(0), split: false }));
        }
        if *self.database.seat.lock().await != self.seat {
            return Err(segment_log_error(SegmentLogError::Fenced));
        }
        self.database.log.stage_erased_reactions(shard, erased).await
    }

    /// Publishes through this seat, or refuses `rtdb/writer-fenced`, as an append does.
    async fn stage_automatic_expiries(&self, edits: Vec<rtdb_writer::writer::row_deadlines::AutomaticExpiryEdits>) -> Result<()> {
        if self.database.ended() {
            return Err(segment_log_error(SegmentLogError::Ended { size: Lsn(0), split: false }));
        }
        if *self.database.seat.lock().await != self.seat {
            return Err(segment_log_error(SegmentLogError::Fenced));
        }
        self.database.log.stage_automatic_expiries(edits).await
    }

    async fn reaction_enrollments(&self) -> Result<Vec<rtdb_fold_persisted::row_deadlines::enrollments::ReactionEnrollment>> {
        self.database.log.reaction_enrollments().await
    }

    /// Adopts through this seat, or refuses `rtdb/writer-fenced`, as an append does.
    async fn adopt_reaction_enrollments(&self, enrollments: Vec<rtdb_fold_persisted::row_deadlines::enrollments::ReactionEnrollment>) -> Result<()> {
        if self.database.ended() {
            return Err(segment_log_error(SegmentLogError::Ended { size: Lsn(0), split: false }));
        }
        if *self.database.seat.lock().await != self.seat {
            return Err(segment_log_error(SegmentLogError::Fenced));
        }
        self.database.log.adopt_reaction_enrollments(enrollments).await
    }

    async fn reaction_restore_basis(&self, cut: Version) -> Result<Option<rtdb_fold_persisted::row_deadlines::ReactionBasis>> {
        self.database.log.reaction_restore_basis(cut).await
    }

    /// Restores through this seat, or refuses `rtdb/writer-fenced`, as an append does.
    async fn restore_reactions(&self, cut: Version, cap: Timestamp, marker: Version, shard: ShardId) -> Result<()> {
        if self.database.ended() {
            return Err(segment_log_error(SegmentLogError::Ended { size: Lsn(0), split: false }));
        }
        if *self.database.seat.lock().await != self.seat {
            return Err(segment_log_error(SegmentLogError::Fenced));
        }
        self.database.log.restore_reactions(cut, cap, marker, shard).await
    }

    async fn version_ceiling(&self) -> Result<Option<Version>> { self.database.log.version_ceiling().await }

    /// Raises through this seat, or refuses `rtdb/writer-fenced`, as an append does.
    async fn raise_version_ceiling(&self, ceiling: Version) -> Result<Version> {
        if self.database.ended() {
            return Err(segment_log_error(SegmentLogError::Ended { size: Lsn(0), split: false }));
        }
        if *self.database.seat.lock().await != self.seat {
            return Err(segment_log_error(SegmentLogError::Fenced));
        }
        self.database.log.raise_version_ceiling(ceiling).await
    }

    /// Adopts through this seat, or refuses `rtdb/writer-fenced`, as an append does.
    async fn adopt_slots(&self, moved: &crate::MovedPlaces, slots: crate::DeadlineSlots, lanes: HandedReactionLanes) -> Result<()> {
        if self.database.ended() {
            return Err(segment_log_error(SegmentLogError::Ended { size: Lsn(0), split: false }));
        }
        if *self.database.seat.lock().await != self.seat {
            return Err(segment_log_error(SegmentLogError::Fenced));
        }
        self.database.log.adopt_slots(moved, slots, lanes).await
    }

    async fn chain(&self, chain: [u8; 32], from: Lsn, through: Lsn) -> Result<[u8; 32]> {
        self.database.log.chain(chain, from, through).await
    }
}

#[cfg(test)]
mod registration_tests {
    use super::*;
    use rtdb_fold_persisted::history::DbHead;

    #[tokio::test]
    async fn memory_owner_loss_preserves_the_original_sealed_successor() -> Result<()> {
        let databases = MemoryShardDatabases::new();
        let owner = Uuid::from_u128(1);
        let successor = Uuid::from_u128(2);
        let other = Uuid::from_u128(3);
        let disposed = Uuid::from_u128(4);
        let evidence = logkeeper_contract::LossEvidence { keepers: Vec::new(), statement: Default::default() };
        assert!(databases.sealed_loss_successor(owner).await.is_err());
        databases.create(owner).await?;
        databases.take_over(owner).await?;
        assert_eq!(databases.sealed_loss_successor(owner).await?, None);
        databases.create(successor).await?;
        databases.declare_lost(owner, successor, evidence.clone()).await?;
        databases.declare_lost(owner, successor, evidence.clone()).await?;
        assert_eq!(databases.declare_lost(owner, other, evidence).await.unwrap_err().code, rtdb_log::errors::DATABASE_ENDED);
        assert!(databases.sealed_loss_successor(other).await.is_err());
        assert_eq!(databases.sealed_loss_successor(owner).await?, Some(successor));
        databases.create(disposed).await?;
        databases.dispose(disposed).await?;
        assert_eq!(databases.sealed_loss_successor(disposed).await?, None);
        Ok(())
    }

    #[tokio::test]
    async fn home_registration_waits_for_the_previous_owners_append_boundary() {
        let log: Arc<dyn HomeLog> = Arc::new(MemoryHomeLog::starting_at(Lsn(1)));
        let old = Home::new(Arc::clone(&log), Default::default(), WriterEpoch(7), Version(0), DbHead::genesis([1; 16]));
        let new = Home::new(Arc::clone(&log), Default::default(), WriterEpoch(8), Version(0), DbHead::genesis([1; 16]));
        let port = OwnLogPort::seated(
            ShardId(1), Arc::new(LocalHome(old)), Arc::new(MemoryShardDatabases::new()), Uuid::from_u128(1), log,
        );
        let appending = port.appending.lock().await;
        let follow = port.follow(Arc::clone(&new));
        tokio::pin!(follow);
        assert!(futures::poll!(&mut follow).is_pending());
        drop(appending);
        follow.await.unwrap();

        let appending = port.appending.lock().await;
        let follow = port.follow_remote(Arc::new(LocalHome(new)));
        tokio::pin!(follow);
        assert!(futures::poll!(&mut follow).is_pending());
        drop(appending);
        follow.await.unwrap();
    }
}
