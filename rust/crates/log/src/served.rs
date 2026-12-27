//! What this process served from unended tails, kept in its served log, and the one place it raises an incident for a
//! claim a declared loss revokes (premise X-4, `RTDB.Log.Served`).
//! RTDB owns the record format, ledger, journal and settlement of these claims.
//! Logkeeper supplies the ordinary head, append, fencing and feed operations.
//!
//! A seated database serves positions of its writer's hot segment before the segment's end is recorded: the writer
//! installs what a quorum acknowledged, and a followed database's replica folds what a quorum answered. Both count
//! keepers' answers without any loss certificate, so a position served may rest on a returning, revoked store.
//!
//! **Write-ahead.** Before a position is served ([`crate::segment_log::Observed::serve`]), the claim it raises is
//! appended to the node's served log, a Logkeeper database of its own ([`ServedLog`]): a
//! [`ServedRecord::Claim`] for the segment through the highest position served, which implies every lower one, so a
//! claim already kept appends nothing. A claim that cannot be made durable is refused, and the position is not served.
//! A read follower and an analytical reader write nothing: a node of their pool keeps the claim in its own served log
//! ([`ClaimKeeper`], [`crate::PoolLog::keep_for_reader`]), raises its incidents, and answers for [`SERVED_CLAIM_LEASE`].
//! The claim cannot live in the segment it is about: the loss that revokes it revokes that segment's stores too.
//!
//! **Settlement.** Every checked head read of the database settles its tails ([`crate::checked_head`],
//! [`Revocations::settle`]): a head that records the served segment's end decides it at once; a head that has moved on
//! sends a lineage walk back, segment by segment, to the record that names that end ([`TailEnd::of_predecessor`]),
//! since a loss rewinds positions and a later segment's base is no end of an earlier one. What a settlement decides is a
//! record to append: [`ServedRecord::Kept`] with the position it keeps through, or [`ServedRecord::Revoked`] with the
//! loss's frontier, whatever claim stands. The settler ([`Revocations::settle_owed`]) appends them and applies each to the
//! ledger once it is in the log, so the Fold judges the claim standing then, including one served after the settlement
//! was decided (Phase 21 09 H11a). An incident is raised only by applying a record that is in the log: a `Revoked` over a
//! claim above its frontier, or a `Claim` above a loss frontier already recorded (`claim_above_loss_once`).
//!
//! **Restart.** The ledger is the Fold of the served log ([`ServedLedger`]). A restarted process replays its log
//! ([`Revocations::open`]), which gives back the incidents it raised before it died and every claim still open, and
//! settles those by the heads it reads next (the host reads each at start). So a process that dies after serving, or a
//! loss followed by any number of segments before a checked read, raises its incident once: never zero, and a replay or
//! a retried append never a second one (`served_run_once`, `served_restart`, `revoked_stays`).
//!
//! **A log that does not come back.** An open or an append that began and did not succeed leaves a [`Break`], and only a
//! successful open or append ends it. The settler opens the log again while there is one, also when nothing is owed, so
//! the break ends by itself once the keepers answer. The host tells an operator of one that lasts. No loss can be
//! declared for a served log, so a node whose served segment lost its keepers for good never keeps a claim again.
//!
//! **After the node.** Another node of the pool settles the log of a node that ended, and ends it ([`crate::ended_node`]).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

mod journal;
mod ledger;
use journal::{ServedLog, ServedLogError};
pub use ledger::{RevocationIncident, ServedClaim};
use ledger::{MAX_LINEAGE_WALK, ServedLedger, ServedRecord, TailEnd};

use bijection_effects::Monotonic;
use logkeeper_contract::{
    BoxFuture, ClockBounds, DbId, DbRef, Head, HeadReads, Heads, EvidenceVerifier, Lsn, Member, SegmentId, SegmentReads,
};
use parking_lot::Mutex;
use rtdb_effects::HeldSince;
use rtdb_value::error::{Anomaly, Result};
use tokio::sync::{Mutex as AsyncMutex, MutexGuard, Notify};
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod breaks;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod served_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod settle_step;

/// What bounds the waits for a former writer of a node's own log to fall silent, as the cell is configured.
#[derive(Clone, Copy)]
pub(crate) struct Silence {
    /// The keepers' quiet window.
    pub(crate) quiet_ms: u64,
    pub(crate) bounds: ClockBounds,
}

impl Silence {
    /// The quiet window that is assumed until [`Revocations::with_quiet_ms`] or
    /// [`EndedNodeLogs::with_quiet_ms`](crate::ended_node::EndedNodeLogs::with_quiet_ms) names the cell's.
    pub(crate) const ASSUMED_QUIET_MS: u64 = 5_000;

    pub(crate) const fn assumed(bounds: ClockBounds) -> Self { Self { quiet_ms: Self::ASSUMED_QUIET_MS, bounds } }

    fn interval(self, remaining_ms: u64) -> Duration {
        logkeeper_contract::fence_retry_after_with_rate(remaining_ms, self.bounds.max_rate_ppm)
    }

    /// No keeper asks for more than its whole quiet window, so every wait that [`served_step::waits_again`] allows fits.
    fn budget_us(self) -> u128 {
        served_step::wait_budget(u64::try_from(self.interval(self.quiet_ms).as_micros()).unwrap_or(u64::MAX))
    }
}

/// Logkeeper owns the quiet window and clock margin. If the full delay
/// cannot fit, return the original refusal without an early retry.
pub(crate) fn fence_wait(spent: &mut Duration, remaining_ms: u64, silence: Silence) -> Option<Duration> {
    let wait = silence.interval(remaining_ms);
    if !served_step::fits_wait_budget(spent.as_micros(), wait.as_micros(), silence.budget_us()) { return None; }
    *spent += wait;
    Some(wait)
}

/// How long a position stays served once its claim is kept.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServedStanding {
    /// This process keeps the claim itself, or the position needs none.
    Kept,
    /// A pool node keeps the claim: the reader stops serving the position [`SERVED_CLAIM_LEASE`] after it asked, a
    /// host suspend included, unless it asks again.
    Asked(HeldSince),
}

impl ServedStanding {
    pub fn lapsed(self, clock: &dyn Monotonic) -> bool {
        match self {
            Self::Kept => served_step::standing_lapsed(true, false),
            Self::Asked(asked) => served_step::standing_lapsed(false, asked.until(SERVED_CLAIM_LEASE, clock).is_some()),
        }
    }
}

/// How long a reader serves a position on one pool node's answer, from before it asked.
/// The claim itself outlives this: the node keeps it until the segment's end settles it.
pub const SERVED_CLAIM_LEASE: Duration = Duration::from_secs(30);

/// A node of the reader's pool that keeps its claims, for a process that writes no database.
pub trait PoolClaims: Send + Sync {
    /// Returns once a node of the pool holds the claim on `segment` of `db` through `position` in its served log.
    /// Asking again for a claim already held adds nothing, so a lost reply is asked again.
    fn keep(&self, db: Uuid, segment: SegmentId, position: Lsn) -> BoxFuture<'_, Result<()>>;
}

/// Who keeps the claims this process raises: closed, by the role its certificate names.
#[derive(Clone)]
pub enum ClaimKeeper {
    /// A pool member keeps its own served log.
    Own(Arc<Revocations>),
    /// A read follower or an analytical reader writes nothing and asks a node of its pool.
    Pool(Arc<dyn PoolClaims>),
}

impl ClaimKeeper {
    /// Keeps `claim` before a reader serves its position ([`Revocations::serve`]).
    pub(crate) async fn serve(
        &self, clock: &dyn Monotonic, db: Uuid, segment: SegmentId, base: Lsn, claim: ServedClaim,
    ) -> Result<ServedStanding> {
        match self {
            Self::Own(revocations) => revocations.serve(db, segment, base, claim).await.map(|()| ServedStanding::Kept),
            Self::Pool(pool) => {
                let asked = HeldSince::now(clock);
                pool.keep(db, segment, claim.position).await?;
                Ok(ServedStanding::Asked(asked))
            }
        }
    }

    /// Settles this process's own claims by a checked head. A pool node settles the claims it keeps for others by the
    /// heads it reads itself.
    pub(crate) fn settle(&self, database: &DbRef, head: &Head) {
        if let Self::Own(revocations) = self { revocations.settle(database, head); }
    }

    pub fn own(&self) -> Option<&Arc<Revocations>> {
        match self {
            Self::Own(revocations) => Some(revocations),
            Self::Pool(_) => None,
        }
    }
}

impl crate::PoolLog {
    /// Keeps, in this node's served log, what a reader of the pool is about to serve from `segment` of `db` through
    /// `position`. The node decides from the head it reads now: the database is in this pool and awake on `segment`,
    /// whose own genesis gives the claim its base. A position below that base lies on sealed predecessors and needs no
    /// claim. The position is the reader's word: one never served can only raise an incident, and none hides one.
    pub async fn keep_for_reader(&self, db: Uuid, segment: SegmentId, position: Lsn) -> Result<()> {
        let own = self.claims().own().ok_or_else(|| Anomaly::from_code(
            crate::errors::REFUSED_FORBIDDEN, "This process keeps no served log",
        ))?;
        let log = self.database(db);
        let head = log.head().await.map_err(crate::log_error)?;
        if head.pool != log.db.pool {
            return Err(crate::log_error(logkeeper_contract::Refusal::NotInScope));
        }
        crate::checked_head(&log, &head.value)?;
        let hot = head.value.segment().filter(|hot| served_step::same_segment(hot.id.0, segment.0)).ok_or_else(|| Anomaly::from_code(
            crate::errors::LOG_UNAVAILABLE, format!("The database's head does not name segment {segment}"),
        ))?;
        if !served_step::needs_claim(position.0, hot.genesis.base.0) { return Ok(()); }
        own.serve(db, segment, hot.genesis.base, ServedClaim { position }).await
    }
}

/// Where the served log is: the roles that open it and the database it is.
struct Opener {
    heads: Arc<dyn Heads>,
    reads: Arc<dyn HeadReads>,
    db: DbRef,
    verifier: Arc<dyn EvidenceVerifier>,
    monotonic: Arc<dyn Monotonic>,
    silence: Silence,
}

/// A walk still owed: the served segment's end lies at or before `at` on its database's lineage.
#[derive(Clone)]
struct Walk {
    /// The database whose lineage is walked: the key home decides a tombstoned segment of it
    /// ([`SegmentReads::genesis`]).
    db: DbRef,
    at: SegmentId,
    members: Vec<Member>,
    steps: usize,
}

trait ReadGenesis {
    fn read(&mut self, walk: &Walk) -> impl std::future::Future<Output = logkeeper_contract::ReadResult<logkeeper_contract::SegmentRef>> + Send;
}

impl ReadGenesis for &(dyn SegmentReads + '_) {
    async fn read(&mut self, walk: &Walk) -> logkeeper_contract::ReadResult<logkeeper_contract::SegmentRef> {
        self.genesis(&walk.db, walk.at, &walk.members).await
    }
}

/// What settlements decided and the settler has not yet put in the log.
#[derive(Default)]
struct Owed {
    records: Vec<ServedRecord>,
    walks: BTreeMap<(DbId, SegmentId), Walk>,
}

/// A dropped pass may already have consumed the only notification. A
/// completed pass returns retry timing to the host, including on failure.
struct WakeOnCancel<'a>(Option<&'a Notify>);

impl Drop for WakeOnCancel<'_> {
    fn drop(&mut self) {
        if let Some(wake) = self.0 {
            wake.notify_one();
        }
    }
}

/// An open or an append of the served log that began and has not succeeded.
pub type Break = breaks::Break<&'static str>;

type Breaks = breaks::Breaks<&'static str>;

/// One open or append. Dropped without a verdict it was cancelled: its break stays, and the settler is woken to open the
/// log again.
struct Attempt<'a> {
    log: &'a Revocations,
    judged: bool,
}

impl Attempt<'_> {
    fn succeeded(mut self) {
        self.judged = true;
        let mut breaks = self.log.breaks.lock();
        *breaks = breaks.succeeded();
    }

    fn failed(mut self, error: Anomaly) -> Anomaly {
        self.judged = true;
        let mut breaks = self.log.breaks.lock();
        *breaks = breaks.refused(error.code.name);
        drop(breaks);
        error
    }
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        if served_step::cancelled(self.judged) {
            self.log.wake.notify_one();
        }
    }
}

/// Monitor Object: the served tails of every database this process served before its segment ended, as the Fold of its
/// served log, and what their settlements still owe the log. One per node ([`crate::PoolLog::for_node`]);
/// [`Self::settle_owed`] is the settler's pass that appends what is owed.
pub struct Revocations {
    opener: Opener,
    log: AsyncMutex<Option<ServedLog>>,
    ledger: Mutex<ServedLedger>,
    owed: Mutex<Owed>,
    wake: Notify,
    breaks: Mutex<Breaks>,
}

impl Revocations {
    /// Open the served log on first use. Check each append with the same
    /// keeper identities as the log whose readers issue these claims.
    pub fn over(
        heads: Arc<dyn Heads>, reads: Arc<dyn HeadReads>, db: DbRef, verifier: Arc<dyn EvidenceVerifier>,
        monotonic: Arc<dyn Monotonic>, bounds: ClockBounds,
    ) -> Self {
        Self {
            opener: Opener { heads, reads, db, verifier, monotonic, silence: Silence::assumed(bounds) },
            log: AsyncMutex::new(None),
            ledger: Mutex::new(ServedLedger::default()),
            owed: Mutex::default(),
            wake: Notify::new(),
            breaks: Mutex::new(Breaks::new()),
        }
    }

    /// The cell's quiet window, from which an opening takes the total time it waits for the previous process.
    pub fn with_quiet_ms(mut self, quiet_ms: u64) -> Self {
        self.opener.silence.quiet_ms = quiet_ms;
        self
    }

    /// Begins an open or an append. One that follows a break belongs to it.
    fn attempt(&self) -> Attempt<'_> {
        let mut breaks = self.breaks.lock();
        *breaks = breaks.begin();
        drop(breaks);
        Attempt { log: self, judged: false }
    }

    /// The break that stands. One that an attempt in flight has only begun counts too: a keeper that never answers
    /// gives no refusal.
    pub fn broken(&self) -> Option<Break> { self.breaks.lock().now() }

    /// Whether the log took an open or an append, and refused none since. One in flight says nothing against it.
    pub fn works(&self) -> bool { self.breaks.lock().works() }

    /// The database that this served log is.
    pub fn database(&self) -> Uuid { Uuid::from_u128(self.opener.db.db.0) }

    /// The segment that the served log's head names, `None` where it names none.
    pub async fn segment(&self) -> Result<Option<SegmentId>> {
        let head = self.opener.reads.head(&self.opener.db).await.map_err(crate::log_error)?;
        Ok(head.and_then(|head| head.value.segment()).map(|segment| segment.id))
    }

    /// Leaves a break to the settler, which opens the log again without waiting for the next claim.
    fn leave_to_settler<T>(&self, answered: Result<T>) -> Result<T> {
        if served_step::left_to_settler(answered.is_err(), self.broken().is_some()) {
            self.wake.notify_one();
        }
        answered
    }

    /// The served log, replayed on opening or after an ambiguous append: the ledger becomes the Fold of its records, so every incident it
    /// raised before a restart is in the feed again, and every claim still open is owed a settlement. Answers the
    /// databases with an open claim, for the caller to read their heads.
    pub async fn open(&self) -> Result<Vec<Uuid>> {
        let _turn = self.leave_to_settler(self.log().await)?;
        Ok(self.ledger.lock().open_databases().into_iter().map(|db| Uuid::from_u128(db.0)).collect())
    }

    /// Whether every open claim of `db` is on the segment that `head` still names. Nothing decides such a claim yet.
    pub(crate) fn only_unended(&self, db: DbId, head: &Head) -> bool {
        self.ledger.lock().open(db).all(|tail| matches!(TailEnd::of(tail.segment(), head), TailEnd::Open))
    }

    /// Whether a settlement still owes the log a record or a walk.
    pub(crate) fn owes(&self) -> bool {
        let owed = self.owed.lock();
        served_step::owes(owed.records.len(), owed.walks.len())
    }

    /// Opens the log anew and answers its head after that, and whether the replay shows an open claim. The writer goes, so
    /// the caller can end the log at that head ([`crate::ended_node`]).
    pub(crate) async fn replayed_head(&self) -> Result<(logkeeper_contract::Versioned<Head>, bool)> {
        *self.log.lock().await = None;
        let mut turn = self.log().await?;
        let open = !self.ledger.lock().open_databases().is_empty();
        let head = self.opener.reads.head(&self.opener.db).await.map_err(crate::log_error)?.ok_or_else(crate::no_head)?;
        *turn = None;
        Ok((head, open))
    }

    /// The same turn covers reading the claim, appending and folding. A
    /// cancelled or failed append leaves no writer here. Its successor must
    /// fence and replay before even an implied claim can be served.
    async fn log(&self) -> Result<MutexGuard<'_, Option<ServedLog>>> {
        let mut turn = self.log.lock().await;
        if turn.is_none() {
            let opening = self.attempt();
            let mut attempt = 0u8;
            let mut spent = Duration::ZERO;
            let (log, replayed) = loop {
                match ServedLog::open(
                    self.opener.heads.as_ref(), self.opener.reads.as_ref(), self.opener.db.clone(),
                    Arc::clone(&self.opener.verifier),
                )
                .await
                {
                    Ok(opened) => break opened,
                    // A fast process restart under the same node identity can reach its own
                    // served log before the previous incarnation's `quiet_ms` silence window
                    // finishes; wait out the remaining silence and retry cleanly.
                    Err(error @ ServedLogError::Write(logkeeper_contract::WriteError::Definite(
                        logkeeper_contract::Refusal::NotSilent { remaining_ms },
                    ))) if served_step::waits_again(attempt) => {
                        let Some(wait) = fence_wait(&mut spent, remaining_ms, self.opener.silence) else {
                            return Err(opening.failed(served_log_error(error)));
                        };
                        attempt += 1;
                        self.opener.monotonic.sleep(wait).await;
                    }
                    Err(error) => return Err(opening.failed(served_log_error(error))),
                }
            };
            opening.succeeded();
            // The record of an incident can be in the log while its answer was lost, or the process ended before the line. So a
            // replay tells what this process has not told: an operator can read one incident twice, and never not at all.
            let told = std::mem::replace(&mut *self.ledger.lock(), replayed.clone());
            untold(&told, &replayed).for_each(raise);
            *turn = Some(log);
        }
        Ok(turn)
    }

    async fn append(&self, turn: &mut MutexGuard<'_, Option<ServedLog>>, records: &[ServedRecord]) -> Result<()> {
        let mut log = turn.take()
            .ok_or_else(|| Anomaly::from_code(crate::errors::LOG_UNAVAILABLE, "The served log is not open"))?;
        let appending = self.attempt();
        let appended = match log.append(records).await {
            // Logkeeper's `Refusal::Expired` guarantees nothing landed on the expired segment, and
            // only a self-seal at the same cursor leaves a seat for this retry.
            // NoWriter discards the turn and forces fenced replay on the next call.
            Err(ServedLogError::Write(logkeeper_contract::WriteError::Definite(
                logkeeper_contract::Refusal::Expired,
            ))) => log.append(records).await,
            answered => answered,
        };
        match appended {
            Ok(()) => appending.succeeded(),
            Err(error) => return Err(appending.failed(served_log_error(error))),
        }
        let mut ledger = self.ledger.lock();
        for record in records {
            if let Some(incident) = ledger.apply(record) {
                raise(&incident);
            }
        }
        **turn = Some(log);
        Ok(())
    }

    /// Keeps `claim`, about to be served by a reader of `db`'s unended `segment` (first position `base`): returns once
    /// the claim is in the served log, or refuses, and then the position must not be served. A claim the one kept
    /// implies appends nothing.
    /// A claim above a loss frontier the log already records is refused: the first raises its incident
    /// (`claim_above_loss_once`); on a tail that loss already revoked it appends and raises nothing
    /// (`ServedLedger::above_loss`, `loss_bounds_claim`).
    pub async fn serve(&self, db: Uuid, segment: SegmentId, base: Lsn, claim: ServedClaim) -> Result<()> {
        let db = DbId(db.as_u128());
        let mut log = self.leave_to_settler(self.log().await)?;
        let (owed, above_loss) = {
            let ledger = self.ledger.lock();
            (ledger.claim(db, segment, base, claim.position), ledger.above_loss(db, segment, claim.position))
        };
        if let Some(record) = owed {
            self.leave_to_settler(self.append(&mut log, &[record]).await)?;
        }
        // Refusal is a property of the position, independent of whether
        // this call emitted an incident or a prior observation absorbed it.
        match above_loss {
            Some(frontier) => Err(not_served(claim.position, segment, frontier)),
            None => Ok(()),
        }
    }

    /// Settles every open tail of `db` by `head`, a head of `db` that has passed its check: what decides a tail now is
    /// owed to the log, and a head that moved on past a tail's segment owes a walk back along its lineage. The settler
    /// ([`Self::settle_owed`]) appends both; the incident is raised when its record is in the log. The walk reads geneses
    /// of `database`, whose key home decides a tombstoned one ([`SegmentReads::genesis`]).
    pub(crate) fn settle(&self, database: &DbRef, head: &Head) {
        let db = database.db;
        let mut owed = self.owed.lock();
        let ledger = self.ledger.lock();
        for tail in ledger.open(db) {
            match TailEnd::of(tail.segment(), head) {
                TailEnd::Before { segment, members } => {
                    owed.walks.entry((db, tail.segment())).or_insert(Walk { db: database.clone(), at: segment, members, steps: 0 });
                }
                end => owed.records.extend(ServedLedger::settlement(db, tail, &end)),
            }
        }
        let any = served_step::owes(owed.records.len(), owed.walks.len());
        drop(ledger);
        drop(owed);
        if any {
            self.wake.notify_one();
        }
    }

    /// Resolves once a settlement owes the log something: the settler ([`Self::settle_owed`]) waits on it between
    /// passes. A settlement made while no one waits is not lost.
    pub async fn owed(&self) { self.wake.notified().await }

    /// One pass of the settler: walks every owed lineage one step at a time to the record that names its served
    /// segment's end (at most [`MAX_LINEAGE_WALK`] segments a pass, resumed at the next), then appends every owed record
    /// and applies it. Whatever fails stays owed. A walk that reaches the lineage's start without meeting the served
    /// segment (a head older than the claim) leaves the claim to the next checked head read.
    pub fn settle_owed<'a>(&'a self, segments: &'a dyn SegmentReads) -> impl std::future::Future<Output = Result<()>> + Send + 'a {
        self.settle_with(segments)
    }

    async fn settle_with(
        &self, mut genesis: impl ReadGenesis,
    ) -> Result<()> {
        let mut wake = WakeOnCancel(Some(&self.wake));
        let walks = self.owed.lock().walks.clone();
        let mut failed = None;
        for (served, walk) in walks {
            if let Err(refused) = self.walk_back(&mut genesis, served, walk).await { failed = Some(refused); }
        }
        let result = self.append_owed().await;
        wake.0 = None;
        result?;
        failed.map_or(Ok(()), Err)
    }

    /// Walks one lineage back for the end of the segment that `served` names, as far as one pass goes. This walk and every
    /// unvisited one stay in the queue while a genesis is awaited, and the observer's lock is never held over I/O.
    async fn walk_back(&self, genesis: &mut impl ReadGenesis, served: (DbId, SegmentId), mut walk: Walk) -> Result<()> {
        let (_, segment_served) = served;
        let start = walk.at;
        loop {
            let read = genesis.read(&walk).await;
            let segment = match read {
                Ok(segment) => segment,
                Err(refusal) => {
                    let refused = crate::log_error(refusal);
                    self.requeue(served, start, walk);
                    return Err(refused);
                }
            };
            match TailEnd::of_predecessor(segment_served, &segment.genesis.predecessor) {
                TailEnd::Before { segment: older, members } => {
                    let db = segment.db().clone();
                    if let Some(steps) = settle_step::walks_on(walk.steps, MAX_LINEAGE_WALK) {
                        walk = Walk { db, at: older, members, steps };
                        continue;
                    }
                    // One pass reads at most MAX_LINEAGE_WALK segments; the walk resumes here at the next pass.
                    if self.requeue(served, start, Walk { db, at: older, members, steps: 0 }) { self.wake.notify_one(); }
                }
                end => self.decide(served, start, &end),
            }
            return Ok(());
        }
    }

    /// Puts the place that a walk from `start` reached in the queue, unless a settlement replaced the walk since.
    fn requeue(&self, served: (DbId, SegmentId), start: SegmentId, reached: Walk) -> bool {
        let mut owed = self.owed.lock();
        let Some(queued) = owed.walks.get_mut(&served) else { return false; };
        let same = served_step::same_segment(queued.at.0, start.0);
        if same { *queued = reached; }
        same
    }

    /// Takes a finished walk from `start` out of the queue and owes the record that its `end` decides, unless a settlement
    /// replaced the walk since.
    fn decide(&self, served: (DbId, SegmentId), start: SegmentId, end: &TailEnd) {
        let (db, segment) = served;
        let ledger = self.ledger.lock();
        let decided = ledger.open(db).find(|tail| served_step::same_segment(tail.segment().0, segment.0))
            .and_then(|tail| ServedLedger::settlement(db, tail, end));
        drop(ledger);
        let mut owed = self.owed.lock();
        if owed.walks.get(&served).is_some_and(|queued| served_step::same_segment(queued.at.0, start.0)) {
            owed.walks.remove(&served);
            owed.records.extend(decided);
        }
    }

    async fn append_owed(&self) -> Result<()> {
        // A break is tried again although nothing is owed: a node that serves nothing would not notice it otherwise.
        if served_step::takes_log(self.broken().is_some(), self.owed.lock().records.len()) {
            let mut turn = self.log().await?;
            // Keep the prefix owed across cancellation. Concurrent head
            // observations only append, and only the turn holder drains.
            let records = self.owed.lock().records.clone();
            if !records.is_empty() {
                let count = records.len();
                self.append(&mut turn, &records).await?;
                self.owed.lock().records.drain(..count);
            }
        }
        Ok(())
    }

    /// Every incident raised, from this process's run or replayed from the served log, with its database, in log
    /// order: the durable feed the one-incident-per-revocation oracle reads.
    pub fn raised(&self) -> Vec<RevocationIncident> { self.ledger.lock().incidents().to_vec() }

    /// The databases with a claim whose segment's end is not yet settled: the settler reads their heads.
    pub fn open_databases(&self) -> Vec<Uuid> {
        self.ledger.lock().open_databases().into_iter().map(|db| Uuid::from_u128(db.0)).collect()
    }

    /// The tails whose segment's end is not yet settled: claims kept, none decided.
    pub fn open_count(&self) -> usize {
        let ledger = self.ledger.lock();
        ledger.open_databases().into_iter().map(|db| ledger.open(db).count()).sum()
    }
}

/// The refusal of a position above a recorded loss frontier: its store was revoked, so it is not served.
fn not_served(position: Lsn, segment: SegmentId, frontier: Lsn) -> Anomaly {
    Anomaly::from_code(
        crate::errors::REFUSED_FORBIDDEN,
        format!("Position {} of segment {} is above its declared loss's frontier {}: not served", position.0, segment, frontier.0),
    )
}

/// The incidents of a replayed ledger that the ledger before it does not hold.
fn untold<'a>(told: &'a ServedLedger, replayed: &'a ServedLedger) -> impl Iterator<Item = &'a RevocationIncident> {
    replayed.incidents().iter().filter(|incident| !told.incidents().contains(incident))
}

/// The one place an incident is reported: when the record that raises it is in the served log. A process reports each once.
fn raise(incident: &RevocationIncident) {
    tracing::error!(
        target: "rtdb::incident",
        db = %Uuid::from_u128(incident.db.0), segment = %incident.segment, position = incident.claim.position.0,
        frontier = incident.frontier.0,
        "A position this process served from an unended tail is above its declared loss's frontier: the store that answered it was revoked",
    );
}

fn served_log_error(error: ServedLogError) -> Anomaly {
    match error {
        ServedLogError::Read(refusal) => crate::log_error(refusal),
        ServedLogError::Write(error) => crate::write_error(error),
        invalid @ (ServedLogError::Undecodable { .. } | ServedLogError::Parked { .. }) =>
            Anomaly::from_code(crate::errors::LOG_FORMAT, invalid.to_string()),
        ServedLogError::NoWriter => Anomaly::from_code(crate::errors::LOG_UNAVAILABLE, "The served log requires a fresh writer and replay"),
    }
}

/// The served log of the node named `node` in `pool` of `cell`: one database per node, the same across its restarts, so
/// a restarted process replays what it served before it died. Its id is the first 16 bytes of
/// `SHA-256("rtdb/served-log\0" ‖ cell ‖ "\0" ‖ node)`.
pub fn node_served_log(cell: logkeeper_contract::CellId, pool: logkeeper_contract::PoolId, node: logkeeper_contract::NodeId) -> DbRef {
    node_log(b"rtdb/served-log\0", cell, pool, node)
}

/// A database that `node` keeps for itself, named by `domain`.
pub(crate) fn node_log(
    domain: &[u8], cell: logkeeper_contract::CellId, pool: logkeeper_contract::PoolId, node: logkeeper_contract::NodeId,
) -> DbRef {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(domain);
    hasher.update(cell.as_str().as_bytes());
    hasher.update(b"\0");
    hasher.update(Uuid::from_u128(node.0).to_string().as_bytes());
    let digest = hasher.finalize();
    DbRef { cell, pool, db: DbId(u128::from_le_bytes(served_step::database_bytes(&digest))) }
}


#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use logkeeper_contract::{CellId, DurablePoint, EndCause, NoRoots, NodeId, RootBasis};
    use logkeeper_testkit::MemoryLog;

    use super::*;

    const DB: Uuid = Uuid::from_u128(1);
    const OTHER: Uuid = Uuid::from_u128(2);

    #[test]
    fn a_fence_wait_spends_the_whole_keeper_interval_or_nothing() {
        let silence = Silence { quiet_ms: 5_000, bounds: ClockBounds::DEFAULT };
        let interval = |remaining| logkeeper_contract::fence_retry_after_with_rate(remaining, ClockBounds::DEFAULT.max_rate_ppm);
        let mut spent = Duration::ZERO;
        for remaining in [0, 900, 6_000] {
            let before = spent;
            assert_eq!(fence_wait(&mut spent, remaining, silence), Some(interval(remaining)));
            assert_eq!(spent, before + interval(remaining));
        }
        let before = spent;
        assert_eq!(fence_wait(&mut spent, 14_000, silence), None);
        assert_eq!(fence_wait(&mut spent, u64::MAX, silence), None);
        assert_eq!(spent, before);
        let budget = interval(5_000) * 4;
        let mut exact = budget - interval(1);
        assert!(fence_wait(&mut exact, 1, silence).is_some());
        assert_eq!(exact, budget);
        assert_eq!(fence_wait(&mut exact, 0, silence), None);
    }

    #[test]
    fn every_allowed_wait_of_the_cells_quiet_window_fits_the_budget() {
        for quiet_ms in [100, 10_000, 29_849, 59_699] {
            for max_rate_ppm in [ClockBounds::DEFAULT.max_rate_ppm, logkeeper_contract::MAX_CLOCK_RATE_PPM] {
                let silence = Silence { quiet_ms, bounds: ClockBounds { max_rate_ppm, ..ClockBounds::DEFAULT } };
                let mut spent = Duration::ZERO;
                let mut waited = 0;
                while served_step::waits_again(waited) {
                    assert!(fence_wait(&mut spent, quiet_ms, silence).is_some(), "wait {waited} of {quiet_ms} ms");
                    waited += 1;
                }
                assert_eq!(fence_wait(&mut spent, 0, silence), None, "nothing is left of {quiet_ms} ms");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_served_log_fence_waits_on_the_injected_port_at_the_cells_rate() {
        use bijection_effects::{Pause, Tick};
        struct Clock(Tick, Mutex<Vec<Duration>>);
        impl Monotonic for Clock {
            fn now(&self) -> Tick { self.0 }
            fn sleep_until(&self, deadline: Tick) -> Pause<'_> {
                Box::pin(async move { self.1.lock().push(deadline - self.0); })
            }
            fn yield_now(&self) -> Pause<'_> { unreachable!() }
            fn cooperate(&self) -> Pause<'_> { unreachable!() }
        }

        let world = world();
        let (mut claims, faults, _) = faulty(&world);
        let clock = Arc::new(Clock(rtdb_effects::system::monotonic().now(), Mutex::default()));
        claims.opener.monotonic = clock.clone();
        claims.opener.silence.bounds = ClockBounds { max_rate_ppm: 3_000, ..ClockBounds::DEFAULT };
        faults.inject(logkeeper_testkit::LogCall::Seal, logkeeper_contract::Refusal::NotSilent { remaining_ms: 900 }.into());
        claims.open().await.unwrap();
        let required = logkeeper_contract::fence_retry_after_with_rate(900, 3_000);
        assert!(required > logkeeper_contract::fence_retry_after(900));
        assert_eq!(clock.1.lock().as_slice(), &[required]);
    }

    /// The served database `id` as its log names it.
    fn database(id: Uuid) -> DbRef {
        DbRef { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("p"), db: DbId(id.as_u128()) }
    }

    #[test]
    fn reopening_uses_the_same_served_database_only_for_the_same_node() {
        let cell = CellId::new("c").unwrap();
        let pool = logkeeper_testkit::test_pool("p");
        let world = world();
        let address = |node: u8| {
            let handle = MemoryLog::handle(
                &world, [node; 32], NodeId(node.into()), cell.clone(), pool.clone(), Arc::new(NoRoots),
            );
            let keys = world.lock().unwrap().segment_keys();
            let verifier = world.lock().unwrap().identities();
            let log = crate::PoolLog::over(
                rtdb_effects::system::monotonic(), Arc::new(logkeeper_testkit::FaultLog::new(handle)),
                keys, verifier, crate::CellLimits::TEST_DEFAULT,
                logkeeper_contract::Scope { cell: cell.clone(), pool: pool.clone() },
            );
            log.claims().own().unwrap().opener.db.clone()
        };
        let first = address(1);
        assert_eq!(first, address(1));
        assert_ne!(first, address(2));
    }

    /// One memory world, shared by every process (restart) of the test.
    fn world() -> Arc<std::sync::Mutex<logkeeper_testkit::MemoryLogWorld>> {
        MemoryLog::world(std::time::Duration::from_millis(50))
    }

    /// A process of the node: its revocations over its served log in `world`, and the log as segment reads.
    fn process(world: &Arc<std::sync::Mutex<logkeeper_testkit::MemoryLogWorld>>) -> (Revocations, Arc<MemoryLog>) {
        let cell = CellId::new("c").unwrap();
        let pool = logkeeper_testkit::test_pool("p");
        let log = Arc::new(MemoryLog::handle(world, [1; 32], NodeId(1), cell.clone(), pool.clone(), Arc::new(NoRoots)));
        let served = node_served_log(cell, pool, logkeeper_contract::LogNode::log_node(&log));
        let verifier = world.lock().unwrap().identities();
        (Revocations::over(
            log.clone(), log.clone(), served, verifier, rtdb_effects::system::monotonic(), ClockBounds::DEFAULT,
        ), log)
    }

    /// A database lost on segment 5 before its first checkpoint: the frontier is 0.
    fn lost_on_five() -> Head {
        let certificate = logkeeper_contract::LossCertificate {
            segment: SegmentId(5),
            round: 1,
            members: Vec::new(),
            evidence: logkeeper_contract::LossEvidence { keepers: Vec::new(), statement: Bytes::new() },
            fences: logkeeper_contract::FenceCertificate::default(),
        };
        Head::End {
            end: Lsn(0),
            root: Some(Bytes::new()),
            chain: [0; 32],
            basis: RootBasis::Lost { durable: DurablePoint::Empty, certificate },
            cause: EndCause::Lost { successor: None },
            last_masking: Lsn(0),
        }
    }

    fn claim(position: u64) -> ServedClaim { ServedClaim { position: Lsn(position) } }

    #[tokio::test]
    async fn an_untrusted_served_ack_withholds_the_read_and_requires_replay() {
        let world = world();
        let (mut reader, _) = process(&world);
        reader.opener.verifier = Arc::new(logkeeper_testkit::TestIdentities::new());
        assert!(reader.open().await.unwrap().is_empty());
        reader.serve(DB, SegmentId(5), Lsn(1), claim(2)).await.unwrap_err();
        assert!(reader.log.lock().await.is_none());
        assert_eq!(reader.open_count(), 0, "an ambiguous append cannot advance the reader's ledger");

        reader.opener.verifier = world.lock().unwrap().identities();
        assert_eq!(reader.open().await.unwrap(), vec![DB], "the rejected acknowledgment's claim was durable");
        assert_eq!(reader.open_count(), 1);
        reader.serve(DB, SegmentId(5), Lsn(1), claim(2)).await.unwrap();
    }

    #[tokio::test]
    async fn a_declared_loss_raises_one_incident_once_its_record_is_in_the_served_log() {
        let world = world();
        let (revocations, segments) = process(&world);
        for position in [1, 2, 2] {
            revocations.serve(DB, SegmentId(5), Lsn(1), claim(position)).await.unwrap();
        }
        revocations.serve(OTHER, SegmentId(6), Lsn(1), claim(1)).await.unwrap();
        revocations.settle(&database(DB), &lost_on_five());
        assert!(revocations.raised().is_empty(), "the incident is raised when its record is in the log, not before");
        revocations.settle_owed(segments.as_ref()).await.unwrap();
        let raised = revocations.raised();
        assert_eq!(
            raised.iter().map(|incident| (incident.segment, incident.claim.position.0, incident.frontier.0)).collect::<Vec<_>>(),
            vec![(SegmentId(5), 2, 0)],
            "one incident, naming the highest position served",
        );
        revocations.settle(&database(DB), &lost_on_five());
        revocations.settle_owed(segments.as_ref()).await.unwrap();
        revocations.serve(DB, SegmentId(5), Lsn(1), claim(3)).await.unwrap_err();
        revocations.settle(&database(DB), &lost_on_five());
        revocations.settle_owed(segments.as_ref()).await.unwrap();
        assert_eq!(
            revocations.raised().len(),
            1,
            "a second settlement raises nothing, and a serve above the loss after the revocation is refused and raises nothing",
        );
        assert_eq!(revocations.open_count(), 1, "another database's tail stays open");
    }

    #[tokio::test]
    async fn a_loss_after_the_node_ended_is_told_by_the_node_that_ends_its_log() {
        let world = world();
        let (ended, _) = process(&world);
        ended.serve(DB, SegmentId(5), Lsn(1), claim(2)).await.unwrap();
        drop(ended);

        let (cell, pool) = (CellId::new("c").unwrap(), logkeeper_testkit::test_pool("p"));
        let log = Arc::new(MemoryLog::handle(&world, [2; 32], NodeId(2), cell.clone(), pool.clone(), Arc::new(NoRoots)));
        let heads = Arc::new(crate::node_heads::NodeHeads::ended(log.clone(), cell, pool, NodeId(1)));
        let served = heads.served().clone();
        let verifier = world.lock().unwrap().identities();
        let settler = Revocations::over(
            heads.clone(), log.clone(), served.clone(), verifier, rtdb_effects::system::monotonic(), ClockBounds::DEFAULT,
        );
        assert_eq!(settler.open().await.unwrap(), vec![DB]);
        assert!(settler.replayed_head().await.unwrap().1, "the claim is open, so the log can't end");

        settler.settle(&database(DB), &lost_on_five());
        assert!(settler.owes() && settler.raised().is_empty());
        settler.settle_owed(log.as_ref()).await.unwrap();
        assert_eq!(settler.raised().len(), 1, "the incident is told before the log ends");
        let (head, open) = settler.replayed_head().await.unwrap();
        assert!(!open);
        let Head::Hot { genesis, .. } = &head.value else { panic!("the replay leaves a segment of this node") };
        assert_eq!(genesis.writer_node, NodeId(2));
        let end = logkeeper_contract::Ending::Terminal { expected_end: Lsn(genesis.base.0 - 1), memo: Bytes::new() };
        heads.seal(logkeeper_contract::SealEnvelope::new(&served, head.version, logkeeper_contract::Next::End(end))).await.unwrap();
        assert!(matches!(log.head(&served).await.unwrap().unwrap().value, Head::End { .. }));
    }

    #[tokio::test]
    async fn cancelling_the_first_genesis_keeps_both_walks_and_wakes_the_next_pass() {
        let world = world();
        let (revocations, _) = process(&world);
        for id in [DB, OTHER] {
            let db = database(id);
            revocations.owed.lock().walks.insert(
                (db.db, SegmentId(5)), Walk { db, at: SegmentId(8), members: Vec::new(), steps: 0 },
            );
        }
        let mut reads = 0;
        {
            struct Pending<'a>(&'a mut usize);
            impl ReadGenesis for Pending<'_> {
                async fn read(&mut self, _: &Walk) -> logkeeper_contract::ReadResult<logkeeper_contract::SegmentRef> {
                    *self.0 += 1;
                    std::future::pending().await
                }
            }
            fn require_send<T: Send>(future: T) -> T { future }
            let pass = require_send(revocations.settle_with(Pending(&mut reads)));
            tokio::pin!(pass);
            assert!(futures::poll!(&mut pass).is_pending());
            assert_eq!(revocations.owed.lock().walks.len(), 2);
        }
        assert_eq!(reads, 1);
        assert!(futures::poll!(Box::pin(revocations.owed())).is_ready());
        let owed = revocations.owed.lock();
        for id in [DB, OTHER] {
            assert_eq!(owed.walks[&(DbId(id.as_u128()), SegmentId(5))].at, SegmentId(8));
        }
    }

    #[tokio::test]
    async fn an_implied_claim_waits_for_the_loss_append_and_is_refused() {
        let world = world();
        let (revocations, _) = process(&world);
        let segment = SegmentId(5);
        revocations.serve(DB, segment, Lsn(1), claim(4)).await.unwrap();
        let mut turn = revocations.log().await.unwrap();
        let pending = revocations.serve(DB, segment, Lsn(1), claim(3));
        tokio::pin!(pending);
        tokio::select! {
            biased;
            _ = &mut pending => panic!("a claim passed an in-flight settlement"),
            _ = std::future::ready(()) => {}
        }
        let lost = ServedRecord::Revoked { db: DbId(DB.as_u128()), segment, frontier: Lsn(1) };
        revocations.append(&mut turn, &[lost]).await.unwrap();
        drop(turn);
        pending.await.unwrap_err();
        assert_eq!(revocations.raised().len(), 1);
    }

    #[tokio::test]
    async fn a_landed_loss_without_local_apply_is_replayed_before_an_implied_claim() {
        let world = world();
        let (revocations, _) = process(&world);
        let segment = SegmentId(5);
        revocations.serve(DB, segment, Lsn(1), claim(4)).await.unwrap();
        // Interrupt after the durable append, before the in-memory fold.
        let lost = ServedRecord::Revoked { db: DbId(DB.as_u128()), segment, frontier: Lsn(1) };
        {
            let mut turn = revocations.log().await.unwrap();
            let mut log = turn.take().unwrap();
            log.append(&[lost]).await.unwrap();
        }
        revocations.serve(DB, segment, Lsn(1), claim(3)).await.unwrap_err();
        revocations.serve(DB, segment, Lsn(1), claim(5)).await.unwrap_err();
        revocations.serve(DB, segment, Lsn(1), claim(1)).await.unwrap();
        let incidents = revocations.raised();
        assert_eq!(incidents.len(), 1);
        assert_eq!(incidents[0].claim, claim(4));
        let (restarted, _) = process(&world);
        restarted.open().await.unwrap();
        assert_eq!(restarted.raised(), incidents);
    }

    #[tokio::test]
    async fn replayed_loss_before_a_delayed_keep_still_refuses_the_first_crossing() {
        let world = world();
        let (reader, _) = process(&world);
        let db = DbId(DB.as_u128());
        let segment = SegmentId(5);
        reader.serve(DB, segment, Lsn(1), claim(2)).await.unwrap();
        {
            // The writer is gone after the records landed, before local apply.
            let mut turn = reader.log().await.unwrap();
            let mut log = turn.take().unwrap();
            log.append(&[
                ServedRecord::Revoked { db, segment, frontier: Lsn(3) },
                ServedRecord::Kept { db, segment, through: Lsn(2) },
            ]).await.unwrap();
        }
        reader.serve(DB, segment, Lsn(1), claim(3)).await.unwrap();
        assert!(reader.raised().is_empty());
        assert!(reader.open_databases().is_empty());
        reader.serve(DB, segment, Lsn(1), claim(4)).await.unwrap_err();
        reader.serve(OTHER, segment, Lsn(1), claim(4)).await.unwrap();
        let (reopened, _) = process(&world);
        assert_eq!(reopened.open().await.unwrap(), vec![OTHER]);
        reopened.serve(DB, segment, Lsn(1), claim(4)).await.unwrap_err();
        assert_eq!(reopened.raised(), vec![RevocationIncident { db, segment, claim: claim(4), frontier: Lsn(3) }]);
    }

    #[tokio::test]
    async fn a_reused_position_keeps_the_old_refusal_and_the_new_settlement() {
        let world = world();
        let (reader, segments) = process(&world);
        reader.serve(DB, SegmentId(5), Lsn(1), claim(4)).await.unwrap();
        reader.settle(&database(DB), &lost_on_five());
        reader.settle_owed(segments.as_ref()).await.unwrap();
        let feed = reader.raised();
        assert_eq!(feed.len(), 1);
        drop(reader);

        let (next, _) = process(&world);
        next.serve(DB, SegmentId(6), Lsn(1), claim(4)).await.unwrap();
        drop(next);

        let (again, _) = process(&world);
        assert_eq!(again.open().await.unwrap(), vec![DB]);
        again.serve(DB, SegmentId(5), Lsn(1), claim(4)).await.unwrap_err();
        again.serve(DB, SegmentId(6), Lsn(1), claim(4)).await.unwrap();
        assert_eq!(again.raised(), feed);
        assert_eq!(again.open_count(), 1);
    }

    #[tokio::test]
    async fn a_restarted_process_replays_its_feed_and_settles_the_claims_it_served_before_it_died() {
        let world = world();
        {
            let (died, segments) = process(&world);
            died.serve(DB, SegmentId(5), Lsn(1), claim(2)).await.unwrap();
            died.serve(OTHER, SegmentId(5), Lsn(1), claim(4)).await.unwrap();
            died.settle(&database(OTHER), &lost_on_five());
            died.settle_owed(segments.as_ref()).await.unwrap();
            assert_eq!(died.raised().len(), 1);
        }
        let (restarted, segments) = process(&world);
        let open = restarted.open().await.unwrap();
        assert_eq!(open, vec![DB], "the claim served before the process died is owed a settlement");
        assert_eq!(restarted.raised().len(), 1, "the feed is replayed, not raised again");
        restarted.settle(&database(DB), &lost_on_five());
        restarted.settle_owed(segments.as_ref()).await.unwrap();
        let raised = restarted.raised();
        assert_eq!(raised.len(), 2, "the claim served before the death raises its one incident after the restart");
        assert_eq!(raised[1].db, DbId(DB.as_u128()));
        let (again, _) = process(&world);
        assert!(again.open().await.unwrap().is_empty());
        assert_eq!(again.raised(), raised, "a second restart replays the same feed");
    }

    #[tokio::test]
    async fn a_head_that_names_no_end_of_the_served_segment_leaves_the_claim_open() {
        let world = world();
        let (revocations, segments) = process(&world);
        revocations.serve(DB, SegmentId(5), Lsn(1), claim(3)).await.unwrap();
        let parked = Head::Cold(logkeeper_contract::ColdImage {
            cut: logkeeper_contract::Cut { through: Lsn(3), chain: [0; 32], last_masking: Lsn(0) },
            root: Bytes::new(),
            basis: RootBasis::Empty,
        });
        revocations.settle(&database(DB), &parked);
        revocations.settle_owed(segments.as_ref()).await.unwrap();
        assert_eq!(revocations.open_count(), 1, "a park whose basis names no segment does not say where segment 5 ended");
        revocations.settle(&database(DB), &lost_on_five());
        revocations.settle_owed(segments.as_ref()).await.unwrap();
        assert_eq!(revocations.raised().len(), 1);
    }

    #[tokio::test]
    async fn a_served_log_segment_expiry_reseals_and_keeps_the_claim() {
        let world = world();
        let cell = CellId::new("c").unwrap();
        let pool = logkeeper_testkit::test_pool("p");
        let base = MemoryLog::handle(&world, [1; 32], NodeId(1), cell.clone(), pool.clone(), Arc::new(NoRoots));
        let faults = Arc::new(logkeeper_testkit::FaultLog::new(base));
        let served = node_served_log(cell, pool, logkeeper_contract::LogNode::log_node(&faults));
        let revocations = Revocations::over(
            Arc::clone(&faults) as Arc<dyn Heads>,
            Arc::clone(&faults) as Arc<dyn HeadReads>,
            served,
            world.lock().unwrap().identities(), rtdb_effects::system::monotonic(), ClockBounds::DEFAULT,
        );
        revocations.serve(DB, SegmentId(5), Lsn(1), claim(1)).await.unwrap();
        // Inject a definite `Refusal::Expired` on the next served-log append, matching segment
        // lifetime expiry on a long-lived node.
        faults.inject(
            logkeeper_testkit::LogCall::Append,
            logkeeper_contract::WriteError::Definite(logkeeper_contract::Refusal::Expired),
        );
        revocations
            .serve(DB, SegmentId(5), Lsn(1), claim(2))
            .await
            .expect("an expired served-log segment must reseal and retry transparently");
        faults.inject(logkeeper_testkit::LogCall::Append, logkeeper_contract::Refusal::Expired.into());
        faults.inject(logkeeper_testkit::LogCall::Reseal, logkeeper_contract::Refusal::Busy.into());
        revocations.serve(DB, SegmentId(5), Lsn(1), claim(3)).await.unwrap_err();
        assert!(revocations.log.lock().await.is_none());
        revocations.serve(DB, SegmentId(5), Lsn(1), claim(2)).await.unwrap();
        assert_eq!(revocations.ledger.lock().open(DbId(DB.as_u128())).next().unwrap().claim(), Some(claim(2)));
        let (restarted, _) = process(&world);
        let open = restarted.open().await.unwrap();
        assert_eq!(open, vec![DB]);
    }

    /// The memory log of `world` behind injected faults, and a served log over it.
    fn faulty(world: &Arc<std::sync::Mutex<logkeeper_testkit::MemoryLogWorld>>)
        -> (Revocations, Arc<logkeeper_testkit::FaultLog<MemoryLog>>, Arc<MemoryLog>)
    {
        let cell = CellId::new("c").unwrap();
        let pool = logkeeper_testkit::test_pool("p");
        let handle = || MemoryLog::handle(world, [1; 32], NodeId(1), cell.clone(), pool.clone(), Arc::new(NoRoots));
        let faults = Arc::new(logkeeper_testkit::FaultLog::new(handle()));
        let served = node_served_log(cell.clone(), pool.clone(), logkeeper_contract::LogNode::log_node(&faults));
        let revocations = Revocations::over(
            Arc::clone(&faults) as Arc<dyn Heads>, Arc::clone(&faults) as Arc<dyn HeadReads>, served,
            world.lock().unwrap().identities(), rtdb_effects::system::monotonic(), ClockBounds::DEFAULT,
        );
        (revocations, faults, Arc::new(handle()))
    }

    #[tokio::test]
    async fn a_broken_served_log_is_opened_again_although_nothing_is_owed() {
        let world = world();
        let (revocations, faults, segments) = faulty(&world);
        assert_eq!(revocations.broken(), None);
        revocations.serve(DB, SegmentId(5), Lsn(1), claim(1)).await.unwrap();
        assert_eq!(revocations.broken(), None);
        assert!(revocations.segment().await.unwrap().is_some(), "the head of an open served log names its segment");

        faults.inject(logkeeper_testkit::LogCall::Append, logkeeper_contract::Refusal::Busy.into());
        let refused = revocations.serve(DB, SegmentId(5), Lsn(1), claim(2)).await.unwrap_err();
        let first = revocations.broken().expect("a failed append breaks the log");
        assert_eq!(first.code, Some(refused.code.name));
        assert!(futures::poll!(Box::pin(revocations.owed())).is_ready(), "the settler is told of the break");

        // Nothing is owed, and the pass still opens the log. A pass that fails leaves the same break.
        faults.inject(logkeeper_testkit::LogCall::Seal, logkeeper_contract::Refusal::Busy.into());
        revocations.settle_owed(segments.as_ref()).await.unwrap_err();
        assert_eq!(revocations.broken().map(|standing| standing.number), Some(first.number));
        revocations.settle_owed(segments.as_ref()).await.unwrap();
        assert_eq!(revocations.broken(), None);

        // A later break is another one.
        faults.inject(logkeeper_testkit::LogCall::Append, logkeeper_contract::Refusal::Busy.into());
        revocations.serve(DB, SegmentId(5), Lsn(1), claim(3)).await.unwrap_err();
        assert!(revocations.broken().unwrap().number > first.number);
    }

    #[test]
    fn a_replay_tells_the_incidents_that_this_process_has_not_told() {
        let db = DbId(DB.as_u128());
        let claimed = ServedRecord::Claim { db, segment: SegmentId(5), base: Lsn(1), position: Lsn(3) };
        let lost = ServedRecord::Revoked { db, segment: SegmentId(5), frontier: Lsn(1) };
        // The append of the loss landed and its answer was lost, so this process applied only the claim.
        let before = ServedLedger::replay(&[claimed]);
        let replayed = ServedLedger::replay(&[claimed, lost]);
        assert_eq!(untold(&before, &replayed).count(), 1);
        assert_eq!(untold(&replayed, &replayed).count(), 0, "a later replay of the same process tells nothing again");
        assert_eq!(untold(&ServedLedger::default(), &replayed).count(), 1, "a new process tells it, because the old one may not have");
    }

    #[test]
    fn a_cancelled_attempt_stays_a_break_and_wakes_the_settler() {
        let (revocations, _, _) = faulty(&world());
        drop(revocations.attempt());
        assert!(revocations.broken().is_some());
        let mut waiting = Box::pin(revocations.owed());
        assert!(futures::FutureExt::now_or_never(waiting.as_mut()).is_some());
        drop(waiting);
        revocations.attempt().succeeded();
        assert_eq!(revocations.broken(), None);
    }
}
