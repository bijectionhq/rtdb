//! Stage 2's shard port (SHARD-v1 §0, §9, V7, §6.8): a shard whose stream lives in its own Logkeeper database appends
//! its frames there itself, and asks home only to sequence and to admit them.
//!
//! [`OwnLogPort`] is the [`ShardPort`] of such a shard. It asks home for grants as a stage-1 port does, but appends each
//! batch to the shard's own log after home admitted it ([`Home::admit_own`]: epochs, grants, stream order) and reports
//! what landed ([`Home::landed_own`]), so home stays the sequencer and the authority of completeness (V5). Before any
//! append, grant or catch-up it appends the frames home owes the shard, in version order: a cross-shard participant's
//! `Slot` and its ending, and a new home's beacon (V7). Those are the frames home appends on the participant's behalf
//! in stage 1; here the participant's own log takes them, at the versions home chose, and their landing is the
//! durability ack of §6.3 step 5.
//!
//! [`ShardDatabases`] creates, takes over and disposes of a shard's own database: born empty (`RootBasis::Empty`), a
//! sibling of home's under the same keepers. Taking one over seats a new writer and fences every earlier one, so an
//! append in flight through an earlier seat lands before the new seat's first, or never: what a reopened stream reads
//! back is final. A database at N = 1 never creates one.

use std::{collections::BTreeMap, sync::{Arc, Mutex}};

use logkeeper_contract::Lsn;
use rtdb_fold_persisted::pages::ShardRoot;
use rtdb_format::log_record::shard::ShardId;
use {rtdb_value::coord::WriterEpoch, rtdb_log::segment_log::{SegmentLogError, segment_log_error}};
use rtdb_value::{error::{Anomaly, Result}, coord::Version, timestamp::Timestamp};
use uuid::Uuid;

use super::home::{admit_terms, coordinates};
use super::home_log::{HomeAppended, HomeLog, LoggedFrame, MemoryHomeLog};
use super::port::{Bound, CommittedFrame, FrameBatch, Forwarded, GrantAsk, Granted, Reopened, ShardPort, SlotAsk, StreamRound, stale};
use super::slots::SlotEnd;
use super::{FailedOver, GIVER_INCOMPLETE, Home, Merged, ShardWriter, StreamTail, give_back, retire, successor_node};

/// The code of an append through a seat a later writer took over: nothing of it was appended.
const FENCED: &str = "rtdb/writer-fenced";

/// Creates, takes over and disposes of the shards' own Logkeeper databases (SHARD-v1 §9 stage 2).
#[async_trait::async_trait]
pub trait ShardDatabases: Send + Sync {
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

    /// A read-only seat on `database`'s log, as a follower opens one (SHARD-v1 §4): it reads the stream back, and
    /// appends nothing.
    async fn reader(&self, database: Uuid) -> Result<Arc<dyn HomeLog>>;

    /// Trims `database`'s log below `root`, its shard's newest root, which home's published root of roots lists
    /// (SHARD-v1 §8 "Trim, stage 2"): every record at or below the root's `through`, a position of this log, may go,
    /// since the shard's replay resumes after it. The caller's trim gate of this log checked that the shard's replay
    /// starts above it. A log that keeps every record answers without trimming.
    async fn trim(&self, database: Uuid, root: &ShardRoot) -> Result<()> {
        let _ = (database, root);
        Ok(())
    }
}

/// The code of a copied adopted tail past `U` (SHARD-v1 §8 merge step 2 in stage 2): the giver flushes first, so its tail
/// above its root is short, and the handoff is tried again.
pub const SHARD_TAIL_OVER_U: &str = "rtdb.shard/tail-over-u";

/// The port of a shard writing its own log (stage 2).
pub struct OwnLogPort {
    shard: ShardId,
    /// Home, which a home failover replaces ([`OwnLogPort::follow`]).
    home: Mutex<Arc<Home>>,
    databases: Arc<dyn ShardDatabases>,
    database: Uuid,
    /// The shard's own log, through the seat this port appends with; a reopen takes the database over.
    log: Mutex<Arc<dyn HomeLog>>,
    /// One append to the own log at a time, so the stream's frames land in version order (V1).
    appending: tokio::sync::Mutex<()>,
}

impl OwnLogPort {
    /// The port of `shard`, whose stream lives in `database`, appended through `log`, the seat
    /// [`ShardDatabases::create`] or [`ShardDatabases::take_over`] gave. Registers the log with home, which reads a
    /// coordinator's installed end from it (§6.6).
    pub fn new(shard: ShardId, home: Arc<Home>, databases: Arc<dyn ShardDatabases>, database: Uuid, log: Arc<dyn HomeLog>) -> Self {
        home.read_own_log(shard, Arc::clone(&log));
        Self {
            shard, home: Mutex::new(home), databases, database, log: Mutex::new(log), appending: tokio::sync::Mutex::new(()),
        }
    }

    /// The database the shard's stream lives in.
    pub fn database(&self) -> Uuid { self.database }

    /// Turns to `home`, the home that took over (V7): it owes this shard a beacon, which the port's next call appends.
    pub fn follow(&self, home: Arc<Home>) {
        home.read_own_log(self.shard, self.log());
        *self.home.lock().unwrap_or_else(|error| error.into_inner()) = home;
    }

    fn home(&self) -> Arc<Home> { Arc::clone(&self.home.lock().unwrap_or_else(|error| error.into_inner())) }

    pub(super) fn log(&self) -> Arc<dyn HomeLog> { Arc::clone(&self.log.lock().unwrap_or_else(|error| error.into_inner())) }

    /// Resolves every lost append to the shard's own log, then appends the frames home owes the shard, in order (§6.8,
    /// V7), until it owes none.
    async fn deliver(&self) -> Result<()> {
        let home = self.home();
        if !home.owes(self.shard) && home.lost_floor(self.shard).is_none() {
            return Ok(());
        }
        let _appending = self.appending.lock().await;
        self.recover_held(&home).await?;
        self.deliver_held(&home).await
    }

    /// Resolves every append to the shard's own log whose outcome was lost, without the writer's reopen (SHARD-v1 §3,
    /// V5, V9): a writer whose lane is idle, or one that died, never reopens, and a frame home owed it was never the
    /// writer's to reopen. The port takes the shard's database over, which fences every earlier seat, its own
    /// included, so nothing lost lands after; it reads the stream back above the lowest lost version and reports it to
    /// home ([`Home::resolve_lost_own`]): a lost frame the log holds landed, and one it does not hold never will. The
    /// shard's epoch stays: the takeover is the fence. Nothing to do when nothing is lost.
    pub async fn recover_lost(&self) -> Result<()> {
        let _appending = self.appending.lock().await;
        self.recover_held(&self.home()).await
    }

    /// [`OwnLogPort::recover_lost`] while this port holds the append.
    async fn recover_held(&self, home: &Arc<Home>) -> Result<()> {
        let Some(floor) = home.lost_floor(self.shard) else { return Ok(()) };
        let log = self.databases.take_over(self.database).await?;
        *self.log.lock().unwrap_or_else(|error| error.into_inner()) = Arc::clone(&log);
        home.read_own_log(self.shard, Arc::clone(&log));
        let read = log.stream_end(self.shard, floor).await?;
        home.resolve_lost_own(self.shard, &read, None);
        Ok(())
    }

    /// [`OwnLogPort::deliver`] while this port holds the append. A batch home refuses is reported refused, and home owes
    /// what it covered again; an append that fails with its outcome unknown is lost, with the rest of the mail, and the
    /// port resolves it at once ([`OwnLogPort::recover_lost`]), so what did not land is owed again, and delivers what
    /// home owes then; a second loss in one call fails it, and the port's next call resolves it.
    async fn deliver_held(&self, home: &Arc<Home>) -> Result<()> {
        let mut recovered = false;
        loop {
            let mail = home.take_mail(self.shard);
            if mail.is_empty() {
                return Ok(());
            }
            let mut mail = mail.into_iter();
            while let Some(batch) = mail.next() {
                if home.admit_own(&batch, true).is_err() {
                    home.refused_own(&batch);
                    continue;
                }
                let settled = vec![None; batch.frames.len()];
                match self.append(&batch, settled).await {
                    Ok((frames, _)) => home.landed_own(self.shard, &frames, &[]),
                    // A fenced seat appended nothing, and a successor's port appends what home owes the shard: the
                    // mail goes back to home, in order.
                    Err(error) if error.code == FENCED => {
                        home.remail(self.shard, std::iter::once(batch).chain(mail).collect());
                        return Err(error);
                    }
                    Err(error) => {
                        // What was not tried is lost with it: it is owed again once the stream's end is known.
                        home.lost_mail_own(self.shard, std::iter::once(batch).chain(mail).collect());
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

    /// Appends `batch`'s frames to the own log as one group at consecutive positions, each sealed under the shard's
    /// epochs with its version as its offset (§11 F2), and answers the frames as committed and the append's seal.
    async fn append(&self, batch: &FrameBatch, settled: Vec<Option<Vec<rtdb_tx::transact::Effect>>>) -> Result<(Vec<CommittedFrame>, HomeAppended)> {
        let log = self.log();
        let first = log.next();
        let logged = batch.frames.iter().zip(settled).enumerate().map(|(offset, (frame, settled))| {
            let at = Lsn(first.0 + offset as u64);
            coordinates(batch, frame.version, at).map(|coordinates| LoggedFrame { coordinates, record: frame.record.clone(), settled })
        }).collect::<Result<Vec<_>>>()?;
        let appended = log.append(logged).await?;
        let frames = batch.frames.iter().enumerate()
            .map(|(offset, frame)| CommittedFrame { version: frame.version, lsn: Lsn(first.0 + offset as u64), record: frame.record.clone() })
            .collect();
        Ok((frames, appended))
    }

    /// Waits on `wait`, home's answer, appending what home owes the shard whenever home owes it more: a coordinator's
    /// own `Slot` and a participant's own ending are among them.
    async fn delivering<T, F, Fut>(&self, wait: F) -> Result<T>
    where
        F: Fn(Arc<Home>) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        loop {
            let home = self.home();
            let mut pushed = home.pushed();
            self.deliver().await?;
            tokio::select! {
                answer = wait(Arc::clone(&home)) => return answer,
                changed = pushed.changed() => if changed.is_err() {
                    return Err(Anomaly::fault("rtdb/transaction-order", "Home stopped while a shard waited on it"));
                },
            }
        }
    }
}

#[async_trait::async_trait]
impl ShardPort for OwnLogPort {
    async fn grant(&self, ask: GrantAsk) -> Result<Granted> {
        loop {
            self.deliver().await?;
            if let Some(granted) = self.home().grant_for(ask.clone(), true).await? {
                return Ok(granted);
            }
        }
    }

    async fn grant_slot(&self, ask: SlotAsk) -> Result<Granted> {
        loop {
            self.deliver().await?;
            if let Some(granted) = self.home().grant_slot_for(ask.clone(), true).await? {
                return Ok(granted);
            }
        }
    }

    async fn slot_durable(&self, slot: Version) -> Result<()> {
        self.delivering(|home| async move { home.slot_durable(slot).await }).await
    }

    async fn slot_end(&self, slot: Version) -> Result<SlotEnd> {
        self.delivering(|home| async move { home.slot_end(slot).await }).await
    }

    /// Admits `batch` with home, appends it to the shard's own log and reports it landed. Home's refusal appends
    /// nothing and releases the batch's versions; an append that fails leaves its outcome unknown, and the stream goes
    /// on above its versions, the shard complete through none of them, until the writer reopens it or the port's next
    /// call resolves it ([`OwnLogPort::recover_lost`]).
    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> {
        let _appending = self.appending.lock().await;
        let home = self.home();
        self.recover_held(&home).await?;
        self.deliver_held(&home).await?;
        let shard = batch.shard;
        let versions: Vec<Version> = batch.frames.iter().map(|frame| frame.version).chain(batch.released.iter().copied()).collect();
        let fence = home.census_fence().await;
        if let Ok(Some(fence)) = fence {
            home.raise_commit_ts(fence);
        }
        let fence_verdict = match fence {
            Ok(Some(fence)) if batch.frames.iter().any(|frame| {
                super::super::pipeline::record_min_commit_ts(&frame.record).is_some_and(|ts| ts < fence)
            }) => Err(stale("The census read fence advanced past the grant's commit time")),
            Ok(_) => Ok(()),
            Err(error) => Err(error),
        };
        let admitted = fence_verdict
            .and_then(|()| home.admit_own(&batch, false))
            .and_then(|()| admit_terms(&batch, self.log().witnessed_lower()))
            .and_then(|()| batch.frames.iter().map(|frame| home.settled_own(shard, &frame.record)).collect::<Result<Vec<_>>>());
        let settled = match admitted {
            Ok(settled) => settled,
            Err(error) => {
                home.release_own(shard, &versions);
                return Err(error);
            }
        };
        if batch.frames.is_empty() {
            home.landed_own(shard, &[], &batch.released);
            return Ok(None);
        }
        match self.append(&batch, settled).await {
            Ok((frames, HomeAppended { seal, upper })) => {
                let last = frames.last().map(|frame| (frame.lsn, frame.version));
                home.landed_own(shard, &frames, &batch.released);
                Ok(last.map(|(lsn, through)| Bound { lsn, seal, through, upper }))
            }
            Err(error) => {
                let written: Vec<Version> = batch.frames.iter().map(|frame| frame.version).collect();
                home.lost_own(shard, &written);
                home.release_own(shard, &batch.released);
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

    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.home().completeness(shard, through).await }

    /// The keepers' witness at the shard's own appends, where its checks that stay with the appender are decided (§5).
    fn witnessed_lower(&self) -> Timestamp { self.log().witnessed_lower() }

    fn lags(&self, shard: ShardId) -> bool { self.home().lags(shard) }

    /// Takes the shard's own database over, so nothing appended through the old seat lands after this, reads its
    /// stream's frames above `after` where they lie, and reports them to home with the versions it is granted again.
    /// The shard's epoch stays: the takeover is the fence (V9). A frame home owed whose append was lost is reported
    /// landed if the log holds it and refused otherwise, so home owes it again.
    async fn reopen(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, owed: Vec<Version>) -> Result<Reopened> {
        let _appending = self.appending.lock().await;
        let home = self.home();
        let log = self.databases.take_over(self.database).await?;
        *self.log.lock().unwrap_or_else(|error| error.into_inner()) = Arc::clone(&log);
        home.read_own_log(shard, Arc::clone(&log));
        let floor = home.lost_floor(shard).map_or(after, |lost| after.min(lost));
        let read = log.stream_end(shard, floor).await?;
        let landed: Vec<CommittedFrame> = read.iter().filter(|frame| frame.version > after).cloned().collect();
        home.reopened_own(shard, epoch, home_epoch, after, &landed, owed)?;
        // Every lost append is resolved from what the log holds; those above `after` were reported with `landed`.
        home.resolve_lost_own(shard, &read, Some(after));
        Ok(Reopened { epoch, landed })
    }
}

/// Moves `shard`'s stream into its own database `database` (SHARD-v1 §9 "Moving a shard to stage 2"): home appends
/// `Prepare`, creates the database born empty, takes a version lease (V7), and appends `Stream`, above whose version
/// the shard's frames go to the new log only. Answers the shard's port over it, which its writer reopens on.
///
/// The caller rests the shard's writer first, so no submission of it through home's log is in flight; one that comes
/// after `Stream` is refused [`SHARD_STALE`](super::SHARD_STALE) and appends nothing. A crash between `Prepare` and
/// `Stream` leaves a prepared database no stream names, which the next home disposes of.
pub async fn move_to_own(home: &Arc<Home>, shard: ShardId, databases: Arc<dyn ShardDatabases>, database: Uuid) -> Result<OwnLogPort> {
    if shard == ShardId::HOME || home.placement().epoch(shard).is_none() {
        return Err(Anomaly::incorrect(super::TOPOLOGY_INVALID, "Only a placed shard other than home moves to its own database"));
    }
    stream_to_own(home, shard, databases, database).await
}

/// Home's side of a move to stage 2 for `shard`, placed already or the receiver of a split still to come (SHARD-v1 §9
/// split step 1): `Prepare`, the database created born empty, a version lease (V7), and `Stream`. Answers its port.
pub(super) async fn stream_to_own(home: &Arc<Home>, shard: ShardId, databases: Arc<dyn ShardDatabases>, database: Uuid) -> Result<OwnLogPort> {
    use rtdb_format::log_record::{Record, shard::ShardRecord};
    if shard == ShardId::HOME {
        return Err(Anomaly::incorrect(super::TOPOLOGY_INVALID, "Home's stream is its own database's log"));
    }
    if home.placement().stream_of(shard).is_some() {
        return Err(Anomaly::incorrect(super::TOPOLOGY_INVALID, "The shard's stream already lives in its own database"));
    }
    home.begin_global(Record::Shard(ShardRecord::Prepare { shard, database }))?.commit().await?;
    let log = databases.create(database).await?;
    home.ensure_lease().await?;
    home.begin_global(Record::Shard(ShardRecord::Stream { shard, database }))?.commit().await?;
    Ok(OwnLogPort::new(shard, Arc::clone(home), databases, database, log))
}

/// Fails over `shard`, whose stream lives in its own database and whose writer on `failed` died (SHARD-v1 §9, stage
/// 2): the shard's Logkeeper failover takes its database over, which fences the dead writer's seat, and the new
/// writer registers its epoch with the sequencer: home's fence bumps it (V9), installs the end of every slot the shard
/// coordinated from its own log (§6.6), and the successor reopens through the port answered here.
pub async fn fail_over_own(
    home: &Arc<Home>, databases: Arc<dyn ShardDatabases>, database: uuid::Uuid, shard: ShardId, nodes: &[String], failed: &str,
) -> Result<(FailedOver, OwnLogPort)> {
    let owned = home.placement().stream_of(shard).map(|own| own.database());
    if owned != Some(database) {
        return Err(Anomaly::incorrect(super::TOPOLOGY_INVALID, "The shard's stream does not live in that database"));
    }
    let log = databases.take_over(database).await?;
    let floor = home.lost_floor(shard);
    let port = OwnLogPort::new(shard, Arc::clone(home), databases, database, Arc::clone(&log));
    let epoch = home.fence(shard).await?;
    // The dead writer never reopens: what it lost is resolved by the takeover and the fence (V9), read back from the
    // log whose end they fixed.
    if let Some(floor) = floor {
        let read = log.stream_end(shard, floor).await?;
        home.resolve_lost_own(shard, &read, None);
    }
    Ok((FailedOver { shard, epoch, node: successor_node(database, shard, nodes, failed).cloned() }, port))
}

/// The giver frames `frames` as stage 2's copied adopted tail ([`rtdb_tx::log_entry::copied_frame`]): a giver's own
/// log is not the receiver's, so the receiver's `Adopted` carries them rather than referencing them.
pub fn copied(frames: &[CommittedFrame]) -> Result<rtdb_format::log_record::shard::AdoptedTail> {
    frames.iter().map(|frame| rtdb_tx::log_entry::copied_frame(frame.version, &frame.record)).collect::<Result<Vec<_>>>()
        .map(rtdb_format::log_record::shard::AdoptedTail::Copied)
}

/// [`copied`], refused [`SHARD_TAIL_OVER_U`] past `unpublished`, the giver's `U` (SHARD-v1 §8 merge step 2: in stage 2
/// the receiver copies at most `U`). Stage 1's trim forces a shard whose own frames above its root exceed `U` to flush
/// (§8 "Trim, stage 1"), and stage 2 keeps the rule in each own log, so a giver that flushed before the handoff holds
/// a tail under `U`; one that did not flushes, and the handoff is tried again.
pub fn copied_within(frames: &[CommittedFrame], unpublished: u64) -> Result<rtdb_format::log_record::shard::AdoptedTail> {
    let tail = copied(frames)?;
    let rtdb_format::log_record::shard::AdoptedTail::Copied(copies) = &tail else { return Ok(tail) };
    let bytes: u64 = copies.iter().map(|copy| copy.len() as u64).sum();
    if bytes > unpublished {
        return Err(Anomaly::new(rtdb_value::error::AnomalyCategory::Busy, SHARD_TAIL_OVER_U, format!(
            "The copied tail holds {bytes} bytes, past the giver's {unpublished}; flush the giver and hand off again")));
    }
    Ok(tail)
}

/// The receiving side of a split into a new stage-2 shard (SHARD-v1 §9 steps 2 and 5, stage 2): once the giver is
/// complete through the `Place`, `receiver`, whose port appends to its own log, takes over the giver's frames above
/// `frontier` through the `Place`, read from the log they lie in ([`tail_across`] where the giver writes its own log),
/// with home's global records over the same versions, and appends `Adopted` to its own log carrying them copied, at
/// most `unpublished` bytes of them ([`copied_within`]): the receiver's log is not the giver's, so no reference into
/// it would read. Idempotent, keyed by the `Place`'s version, as stage 1's [`super::adopt`] is.
pub async fn adopt_own(
    home: &Home, home_log: &dyn StreamTail, giver_log: Option<(&dyn HomeLog, Version)>, handoff: &super::Handoff,
    receiver: &mut ShardWriter, frontier: Version, unpublished: u64,
) -> Result<Option<Bound>> {
    if receiver.shard() != handoff.receiver {
        return Err(Anomaly::incorrect(super::TOPOLOGY_INVALID, "Only the shard a Place gave places to adopts its tail"));
    }
    if receiver.adopted(handoff.place) {
        return Ok(None);
    }
    if !home.complete_through(handoff.giver, handoff.place) {
        return Err(Anomaly::new(rtdb_value::error::AnomalyCategory::Busy, GIVER_INCOMPLETE,
            "The giver holds a version below the Place it has not written; adopt once it is complete"));
    }
    let frames = match giver_log {
        Some((own, since)) => tail_across(home_log, own, handoff.giver, since, frontier, handoff.place).await?,
        None => home_log.tail(handoff.giver, frontier, handoff.place).await?,
    };
    let tail = copied_within(&frames, unpublished)?;
    let applied = receiver.applied_through();
    let unapplied: Vec<CommittedFrame> = frames.iter().filter(|frame| frame.version > applied).cloned().collect();
    let globals = if handoff.giver == ShardId::HOME {
        // Home's own tail holds its global records.
        Vec::new()
    } else {
        super::topology::global_records(home_log, frontier.max(applied), handoff.place).await?
    };
    receiver.apply_tail(&unapplied, globals, handoff.place, &handoff.places).await?;
    receiver.zero_census_moments()?;
    receiver.append_adopted(handoff.place, handoff.giver, None, tail).await
}

/// `shard`'s committed frames in `(after, through]` across the two logs its stream has lived in: home's log through
/// its `Stream` at `since`, and its own log above it.
pub async fn tail_across(
    home_log: &dyn StreamTail, own_log: &dyn HomeLog, shard: ShardId, since: Version, after: Version, through: Version,
) -> Result<Vec<CommittedFrame>> {
    let mut frames = if after < since { home_log.tail(shard, after, through.min(since)).await? } else { Vec::new() };
    if through > since {
        frames.extend(own_log.stream_end(shard, after.max(since)).await?.into_iter().filter(|frame| frame.version <= through));
    }
    Ok(frames)
}

/// Merges `giver`, a shard whose stream lives in its own database, into home (SHARD-v1 §8 in stage 2), which moves its
/// stream back to home's log: home appends `Place{R_B -> H}`; once the giver is complete through it, home's writer
/// takes over the giver's tail above its root, read across both logs, as a copied `Adopted`, and re-admits the giver's
/// files; the giver ends, home appends `Stream{shard -> nil}`, and the giver's database is disposed of (TERM-v1).
///
/// The giver flushes first where its tail is long: a copied tail carries at most `unpublished` bytes, `U`, past which it
/// is refused [`SHARD_TAIL_OVER_U`] before anything is adopted, and a tail transaction at or below home's head is refused [`SHARD_TAIL_BELOW_HEAD`](super::SHARD_TAIL_BELOW_HEAD) as stage 1 refuses it.
pub async fn merge_own_into_home(
    home: &Arc<Home>, home_log: &dyn StreamTail, port: &OwnLogPort, databases: &dyn ShardDatabases, mut giver: ShardWriter,
    home_writer: &mut ShardWriter, giver_root: Option<rtdb_fold_persisted::pages::ShardRoot>, unpublished: u64,
) -> Result<Merged> {
    use rtdb_format::log_record::{Record, shard::ShardRecord};
    let shard = giver.shard();
    let own = home.placement().stream_of(shard)
        .ok_or_else(|| Anomaly::incorrect(super::TOPOLOGY_INVALID, "The giver's stream lives in home's log"))?;
    if own.database() != port.database() || home_writer.shard() != ShardId::HOME {
        return Err(Anomaly::incorrect(super::TOPOLOGY_INVALID, "A stage-2 merge moves a shard's own stream into home's"));
    }
    let handoff = give_back(home, &mut giver, home_writer).await?;
    if !home.complete_through(shard, handoff.place) {
        return Err(Anomaly::new(rtdb_value::error::AnomalyCategory::Busy, GIVER_INCOMPLETE,
            "The giver holds a version below the Place it has not written; merge once it is complete"));
    }
    let adopted = if home_writer.adopted(handoff.place) {
        None
    } else {
        let frames = tail_across(home_log, port.log().as_ref(), shard, Version(own.since), giver.head().catalog.frontier(), handoff.place).await?;
        let tail = copied_within(&frames, unpublished)?;
        let before = home_writer.head().meta.census_fold().clone();
        home_writer.apply_tail(&frames, Vec::new(), handoff.place, &handoff.places).await?;
        let root = giver_root.as_ref().map(|root| root.root.digest);
        let adopted = home_writer.append_adopted(handoff.place, shard, root, tail).await?;
        let at = adopted.as_ref().map_or(handoff.place, |bound| bound.through);
        let mut merged_census = before;
        merged_census.readmit(giver.head().meta.census_fold())?;
        home_writer.readmit_with_census(at, giver.head(), merged_census).await?;
        adopted
    };
    let ended = retire(giver, home_writer)?;
    home.begin_global(Record::Shard(ShardRecord::Stream { shard, database: uuid::Uuid::nil() }))?.commit().await?;
    databases.dispose(port.database()).await?;
    Ok(Merged { handoff, adopted, ended })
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
            Err(error) if error.code == "rtdb/unknown-database" || error.code == "rtdb/database-ended" => {}
            Err(error) => return Err(error),
        }
    }
    Ok(disposed)
}

/// Shard databases in memory, for tests and the simulator: each a [`MemoryHomeLog`] whose seats a takeover fences.
#[derive(Default)]
pub struct MemoryShardDatabases {
    databases: Mutex<BTreeMap<Uuid, Arc<MemoryShardDatabase>>>,
}

struct MemoryShardDatabase {
    log: MemoryHomeLog,
    /// The seat that may append: every earlier seat is fenced.
    seat: Mutex<u64>,
    disposed: Mutex<bool>,
}

/// A writer's seat on a memory shard database.
struct MemorySeat {
    database: Arc<MemoryShardDatabase>,
    seat: u64,
}

impl MemoryShardDatabases {
    pub fn new() -> Self { Self::default() }

    /// Every frame `database` holds, at its log position; `None` for a database never created.
    pub fn frames(&self, database: Uuid) -> Option<Vec<(Lsn, LoggedFrame)>> {
        self.database(database).ok().map(|database| database.log.frames())
    }

    /// A reader of `database`'s log, as a follower opens one: it reads the stream back, and appends nothing.
    pub fn reader(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> {
        Ok(Arc::new(MemorySeat { database: self.database(database)?, seat: 0 }))
    }

    /// Whether `database` exists and has not been disposed of.
    pub fn live(&self, database: Uuid) -> bool {
        self.database(database).is_ok_and(|database| !*database.disposed.lock().unwrap_or_else(|error| error.into_inner()))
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
            return Err(Anomaly::new(rtdb_value::error::AnomalyCategory::Conflict, "rtdb/database-exists",
                "A shard database is created once"));
        }
        let created = Arc::new(MemoryShardDatabase {
            log: MemoryHomeLog::starting_at(Lsn(1)), seat: Mutex::new(1), disposed: Mutex::new(false),
        });
        databases.insert(database, Arc::clone(&created));
        Ok(Arc::new(MemorySeat { database: created, seat: 1 }))
    }

    async fn take_over(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> {
        let database = self.database(database)?;
        let seat = {
            let mut seat = database.seat.lock().unwrap_or_else(|error| error.into_inner());
            *seat += 1;
            *seat
        };
        Ok(Arc::new(MemorySeat { database, seat }))
    }

    async fn dispose(&self, database: Uuid) -> Result<()> {
        let database = self.database(database)?;
        *database.disposed.lock().unwrap_or_else(|error| error.into_inner()) = true;
        *database.seat.lock().unwrap_or_else(|error| error.into_inner()) += 1;
        Ok(())
    }

    async fn reader(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> { MemoryShardDatabases::reader(self, database) }

    /// Drops every frame of `database`'s log at or below the root's `through`.
    async fn trim(&self, database: Uuid, root: &ShardRoot) -> Result<()> {
        self.database(database)?.log.trim_through(Lsn(root.through.0));
        Ok(())
    }
}

#[async_trait::async_trait]
impl HomeLog for MemorySeat {
    fn next(&self) -> Lsn { self.database.log.next() }

    fn witnessed_lower(&self) -> Timestamp { self.database.log.witnessed_lower() }

    /// Appends through this seat, or refuses `rtdb/writer-fenced`, appending nothing, once a later seat took over or the
    /// database was disposed of.
    async fn append(&self, frames: Vec<LoggedFrame>) -> Result<HomeAppended> {
        if *self.database.disposed.lock().unwrap_or_else(|error| error.into_inner()) {
            return Err(segment_log_error(SegmentLogError::Ended { size: Lsn(0), split: false }));
        }
        if *self.database.seat.lock().unwrap_or_else(|error| error.into_inner()) != self.seat {
            return Err(segment_log_error(SegmentLogError::Fenced));
        }
        self.database.log.append(frames).await
    }

    async fn stream_end(&self, shard: ShardId, after: Version) -> Result<Vec<CommittedFrame>> {
        StreamTail::tail(&self.database.log, shard, after, Version(u64::MAX)).await
    }

    async fn chain(&self, chain: [u8; 32], from: Lsn, through: Lsn) -> Result<[u8; 32]> {
        self.database.log.chain(chain, from, through).await
    }
}
