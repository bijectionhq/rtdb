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
use rtdb_format::log_record::shard::ShardId;
use rtdb_log::segment_log::{Epoch, SegmentLogError, segment_log_error};
use rtdb_value::{error::{Anomaly, Result}, position::Version, timestamp::Timestamp};
use uuid::Uuid;

use super::home::{admit_terms, coordinates};
use super::home_log::{HomeAppended, HomeLog, LoggedFrame, MemoryHomeLog};
use super::port::{Bound, CommittedFrame, FrameBatch, Forwarded, GrantAsk, Granted, Reopened, ShardPort, SlotAsk, StreamRound};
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
}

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
    /// The batches home owed the shard whose append failed with the outcome unknown: the next reopen reads back
    /// whether each landed.
    lost: Mutex<Vec<FrameBatch>>,
}

impl OwnLogPort {
    /// The port of `shard`, whose stream lives in `database`, appended through `log`, the seat
    /// [`ShardDatabases::create`] or [`ShardDatabases::take_over`] gave. Registers the log with home, which reads a
    /// coordinator's installed end from it (§6.6).
    pub fn new(shard: ShardId, home: Arc<Home>, databases: Arc<dyn ShardDatabases>, database: Uuid, log: Arc<dyn HomeLog>) -> Self {
        home.read_own_log(shard, Arc::clone(&log));
        Self {
            shard, home: Mutex::new(home), databases, database, log: Mutex::new(log), appending: tokio::sync::Mutex::new(()),
            lost: Mutex::new(Vec::new()),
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

    fn log(&self) -> Arc<dyn HomeLog> { Arc::clone(&self.log.lock().unwrap_or_else(|error| error.into_inner())) }

    /// Appends the frames home owes the shard, in order (§6.8, V7), until it owes none.
    async fn deliver(&self) -> Result<()> {
        let home = self.home();
        if !home.owes(self.shard) {
            return Ok(());
        }
        let _appending = self.appending.lock().await;
        self.deliver_held(&home).await
    }

    /// [`OwnLogPort::deliver`] while this port holds the append. A batch home refuses is reported refused, and home owes
    /// what it covered again; an append that fails leaves the rest owed and fails the call, and the writer's reopen
    /// reads back what landed.
    async fn deliver_held(&self, home: &Arc<Home>) -> Result<()> {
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
                        let versions: Vec<Version> = batch.frames.iter().map(|frame| frame.version).collect();
                        home.lost_own(self.shard, &versions);
                        let mut lost = self.lost.lock().unwrap_or_else(|error| error.into_inner());
                        lost.push(batch);
                        // What was not tried is owed still; the reopen hands it back once the stream's end is known.
                        lost.extend(mail);
                        return Err(error);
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
    /// on above its versions until the writer reopens it.
    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> {
        let _appending = self.appending.lock().await;
        let home = self.home();
        self.deliver_held(&home).await?;
        let shard = batch.shard;
        let versions: Vec<Version> = batch.frames.iter().map(|frame| frame.version).chain(batch.released.iter().copied()).collect();
        let admitted = home.admit_own(&batch, false)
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

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: Epoch) -> Result<StreamRound> {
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
    async fn reopen(&self, shard: ShardId, epoch: u64, home_epoch: Epoch, after: Version, owed: Vec<Version>) -> Result<Reopened> {
        let _appending = self.appending.lock().await;
        let home = self.home();
        let log = self.databases.take_over(self.database).await?;
        *self.log.lock().unwrap_or_else(|error| error.into_inner()) = Arc::clone(&log);
        home.read_own_log(shard, Arc::clone(&log));
        let lost: Vec<FrameBatch> = std::mem::take(&mut *self.lost.lock().unwrap_or_else(|error| error.into_inner()));
        let floor = lost.iter().flat_map(|batch| batch.frames.iter().map(|frame| frame.version)).min()
            .map_or(after, |first| after.min(Version(first.0.saturating_sub(1))));
        let read = log.stream_end(shard, floor).await?;
        let landed: Vec<CommittedFrame> = read.iter().filter(|frame| frame.version > after).cloned().collect();
        home.reopened_own(shard, epoch, home_epoch, after, &landed, owed)?;
        for batch in lost {
            let (held, missing): (Vec<_>, Vec<_>) = batch.frames.iter()
                .partition(|frame| read.iter().any(|landed| landed.version == frame.version));
            if !held.is_empty() {
                // Those above `after` were reported with `landed`.
                let frames: Vec<CommittedFrame> = read.iter()
                    .filter(|landed| landed.version <= after && held.iter().any(|frame| frame.version == landed.version))
                    .cloned().collect();
                home.landed_own(shard, &frames, &[]);
            }
            if !missing.is_empty() {
                home.refused_own(&FrameBatch { frames: missing.into_iter().cloned().collect(), ..batch.clone() });
            }
        }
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
    use rtdb_format::log_record::{Record, shard::ShardRecord};
    if shard == ShardId::HOME || home.placement().epoch(shard).is_none() {
        return Err(Anomaly::incorrect(super::TOPOLOGY_INVALID, "Only a placed shard other than home moves to its own database"));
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
    let port = OwnLogPort::new(shard, Arc::clone(home), databases, database, log);
    let epoch = home.fence(shard).await?;
    Ok((FailedOver { shard, epoch, node: successor_node(database, shard, nodes, failed).cloned() }, port))
}

/// The giver frames `frames` as stage 2's copied adopted tail ([`rtdb_tx::log_entry::copied_frame`]): a giver's own
/// log is not the receiver's, so the receiver's `Adopted` carries them rather than referencing them.
pub fn copied(frames: &[CommittedFrame]) -> Result<rtdb_format::log_record::shard::AdoptedTail> {
    frames.iter().map(|frame| rtdb_tx::log_entry::copied_frame(frame.version, &frame.record)).collect::<Result<Vec<_>>>()
        .map(rtdb_format::log_record::shard::AdoptedTail::Copied)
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
/// The giver flushes first where its tail is long: a copied tail carries at most `U` bytes, and a tail transaction at or
/// below home's head is refused [`SHARD_TAIL_BELOW_HEAD`](super::SHARD_TAIL_BELOW_HEAD) as stage 1 refuses it.
pub async fn merge_own_into_home(
    home: &Arc<Home>, home_log: &dyn StreamTail, port: &OwnLogPort, databases: &dyn ShardDatabases, mut giver: ShardWriter,
    home_writer: &mut ShardWriter, giver_root: Option<rtdb_fold_persisted::pages::ShardRoot>,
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
        home_writer.apply_tail(&frames, Vec::new(), handoff.place, &handoff.places)?;
        let root = giver_root.as_ref().map(|root| root.root.digest);
        home_writer.append_adopted(handoff.place, shard, root, copied(&frames)?).await?
    };
    let at = adopted.as_ref().map_or(handoff.place, |bound| bound.through);
    home_writer.readmit(at, giver.head()).await?;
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
