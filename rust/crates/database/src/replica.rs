//! The `Replica` Active Object of a followed database, outside `rtdb-writer` (Pass E §3.4 Item 7, X6).
//!
//! A replica owns its database's passive [`rtdb_tx::follower::Follower`] on its own task and drives it itself: it looks at
//! the end of the database's log, more seldom while nothing is written, folds the log through it, and publishes the
//! [`AppliedHead`] Monitor readers capture from, with the database's erase masks applied. No reader drives it, so a
//! followed head keeps pace with the log whether or not anyone reads it.
//!
//! A read addresses a follower by the least cut it must see ([`ReplicaHandle::admitted`]): the follower admits its
//! applied head once that head is at or above the cut, waiting a bounded time for it, and refuses `rtdb/basis-ahead`
//! (retryable) when it has not applied the cut by then; it never answers below the cut it was asked for. A database's
//! visibility history is part of the head the follower folds, so a follower serves every database a writer serves.
//!
//! An erase stages no event for the rows it takes, and only its ledger entry lets the masks hide them. So the replica shows
//! no cut that holds an erase of its database before its masks hold it too: until then it answers at the cut before, where
//! the rows stood, and asks for the entry itself ([`HeldBack`]).
//!
//! A replica follows the log and not one of its writers, so a roll and a takeover are records like any other to it. Once
//! the log says that nobody writes it, because the database is parked, ended or gone from this pool, the replica follows no
//! further and publishes that it [ended](AppliedHead::ended): its holder opens the database afresh for the next read.
//!
//! The end of a log that is still written rests on no loss certificate, so a position that a replica serves may rest on a
//! store that a later declared loss revokes (residual R-04a of X-4). Each position it publishes is first kept as a served
//! claim in a served log, which outlives the replica and the process: a pool member's own, or, for a follower process,
//! which writes nothing, that of a node of its pool. A pool node's answer lasts [`SERVED_CLAIM_LEASE`]; each turn asks
//! again well before it ends, and a head whose claim lapsed is read no more until it is kept again. Whoever keeps the claims
//! settles them by the log's end, and raises one incident for each that a declared loss revokes.
//!
//! On promotion, [`ReplicaHandle::promote`] ends the replica task and returns the `Follower` by value so the lifecycle
//! Active Object can pass it into `Writer::open`. Dropping every handle ends the task.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod answer;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod follow_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publication;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replica_step;

use rtdb_value::error::public;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::Duration;

use bijection_effects::{Monotonic, Tick};
use rtdb_effects::HeldSince;
use rtdb_domain::plaintext_hold::{PlaintextPlace, fits};

mod last_seen;
use last_seen::LastSeen;
use rtdb_fold_persisted::head::HeadState;
use rtdb_log::{CommittedPacket, RtdbLog, State, StorageRefusal};
use rtdb_served::claims::{ClaimKeeper, SERVED_CLAIM_LEASE, ServedStanding};
use rtdb_tx::follower::Follower;
use rtdb_storage_encoding::coord::{Cut as Basis, DatabaseId, Lsn, WriterEpoch};
use rtdb_value::error::{Anomaly, Result};
use rtdb_writer::{
    FollowerSeed,
    runtime::{AuthenticatedOpening, FollowedServices, ReadPipeline},
};
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio_util::task::AbortOnDropHandle;

use self::answer::{Answer, answer};
use self::follow_step::{Notice, TurnEnd, next_pause, notice, turn_end};
use self::publication::{Publication, publication};

/// Default bounded capacity of one database's push-tail ring before a stalled subscriber observes `Lagged`.
pub const DEFAULT_PUSH_FEED_CAPACITY: usize = 256;

/// What a follower does on a [`PushBatchNotification`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PushVerdict {
    /// The batch is past what the follower applied: read the log through `lsn` now.
    TargetFetch { lsn: Lsn },
    /// The follower applied the batch.
    AlreadyApplied,
    /// The notification is of another database: ignored.
    Foreign,
}

/// The end of a packet that the log confirmed as committed. It only wakes a follower, which applies what it reads itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PushBatchNotification {
    cut: Basis,
    lsn: Lsn,
}

impl PushBatchNotification {
    /// Asks `log` whether it committed `packet`.
    pub fn confirmed(packet: &CommittedPacket, log: &dyn RtdbLog) -> Result<Self> {
        let lsn = packet.verify(log).map_err(StorageRefusal::anomaly)?.through();
        let cut = packet.frame(lsn).ok_or_else(|| StorageRefusal::IntegrityFault.anomaly())?.cut;
        Ok(Self { cut, lsn })
    }

    /// A notification of a packet that no log committed.
    #[cfg(any(test, feature = "test-support"))]
    pub fn fixture(cut: Basis, lsn: Lsn) -> Self { Self { cut, lsn } }

    pub fn database(&self) -> DatabaseId { self.cut.database }
    pub fn cut(&self) -> Basis { self.cut }
    pub fn lsn(&self) -> Lsn { self.lsn }

    /// What a follower of `database` that applied the log through `applied` does on this notification.
    pub fn verdict(&self, database: DatabaseId, applied: Lsn) -> PushVerdict {
        match notice(self.database() == database, self.lsn.0, applied.0) {
            Notice::Ignored => PushVerdict::Foreign,
            Notice::Applied => PushVerdict::AlreadyApplied,
            Notice::Fetch => PushVerdict::TargetFetch { lsn: self.lsn },
        }
    }
}

/// Non-blocking result of publishing a [`PushBatchNotification`] on a [`ReplicaPushFeed`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublishOutcome {
    /// Delivered to `count` subscribed follower replicas without blocking.
    Delivered(usize),
    /// No follower replica was subscribed; notification was dropped without error.
    NoSubscribers,
}

/// Event received by a follower replica on its [`PushSubscription`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PushRecv {
    /// A committed batch notification arrived.
    Batch(PushBatchNotification),
    /// The bounded ring overflowed because this follower fell behind; read the log to its end.
    Lagged { skipped: u64 },
    /// Every publisher handle closed; go on looking at the log.
    Closed,
}

/// Bounded, non-blocking push-tail broadcast feed for one database's follower replicas (Monitor Object).
///
/// Publishing is strictly synchronous and O(1): slow or disconnected followers never backpressure the primary writer.
#[derive(Clone, Debug)]
pub struct ReplicaPushFeed {
    sender: broadcast::Sender<PushBatchNotification>,
    capacity: usize,
    published: Arc<AtomicU64>,
    dropped_no_subscribers: Arc<AtomicU64>,
}

impl Default for ReplicaPushFeed {
    fn default() -> Self {
        Self::new(DEFAULT_PUSH_FEED_CAPACITY)
    }
}

impl ReplicaPushFeed {
    /// Creates a bounded push feed retaining at most `capacity.max(1)` unread notifications per subscriber.
    pub fn new(capacity: usize) -> Self {
        let capacity = replica_step::push_feed_capacity(capacity);
        let (sender, _) = broadcast::channel(capacity);
        Self {
            sender,
            capacity,
            published: Arc::new(AtomicU64::new(0)),
            dropped_no_subscribers: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Publishes `notification` to all current subscribers without ever blocking or awaiting them.
    pub fn publish(&self, notification: PushBatchNotification) -> PublishOutcome {
        self.published.fetch_add(1, Ordering::Relaxed);
        match self.sender.send(notification) {
            Ok(receivers) => PublishOutcome::Delivered(receivers),
            Err(_) => {
                self.dropped_no_subscribers.fetch_add(1, Ordering::Relaxed);
                PublishOutcome::NoSubscribers
            }
        }
    }

    /// Subscribes a follower replica to future committed batch notifications on this feed.
    pub fn subscribe(&self) -> PushSubscription {
        PushSubscription { rx: self.sender.subscribe() }
    }

    pub fn subscriber_count(&self) -> usize {
        self.sender.receiver_count()
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    #[cfg(test)]
    pub fn published_count(&self) -> u64 {
        self.published.load(Ordering::Relaxed)
    }
}

/// One follower replica's subscription to a [`ReplicaPushFeed`].
pub struct PushSubscription {
    rx: broadcast::Receiver<PushBatchNotification>,
}

impl PushSubscription {
    /// Waits for the next push notification, a coalesced lag marker, or channel close.
    pub async fn recv(&mut self) -> PushRecv {
        match self.rx.recv().await {
            Ok(notification) => PushRecv::Batch(notification),
            Err(broadcast::error::RecvError::Lagged(skipped)) => PushRecv::Lagged { skipped },
            Err(broadcast::error::RecvError::Closed) => PushRecv::Closed,
        }
    }

    /// Drains any burst already buffered behind `initial` without blocking, coalescing to the highest LSN for the same
    /// database or surfacing `Lagged` so the replica jumps straight to the latest committed head in one read of the log.
    pub fn try_coalesce_after(&mut self, mut latest: PushBatchNotification) -> PushRecv {
        let mut total_skipped: u64 = 0;
        loop {
            match self.rx.try_recv() {
                Ok(next) => {
                    latest = replica_step::coalesced_batch(
                        next.database() == latest.database(), next.lsn.0, latest.lsn.0, next, latest,
                    );
                }
                Err(broadcast::error::TryRecvError::Lagged(skipped)) => {
                    total_skipped = replica_step::coalesced_skipped_add(total_skipped, skipped);
                }
                Err(broadcast::error::TryRecvError::Empty | broadcast::error::TryRecvError::Closed) => {
                    return coalesced_push_recv(total_skipped, latest);
                }
            }
        }
    }
}

fn coalesced_push_recv(total_skipped: u64, latest: PushBatchNotification) -> PushRecv {
    match replica_step::burst_lag(total_skipped) {
        Some(skipped) => PushRecv::Lagged { skipped },
        None => PushRecv::Batch(latest),
    }
}

const REPLICA_CAPACITY: usize = 32;
/// The pauses in milliseconds between two looks at the end of the log that no hint asked for. They grow while nothing is
/// written.
const LOOK_AGAIN_FIRST: u64 = 50;
const LOOK_AGAIN_MOST: u64 = 1_000;
/// How long the replica pauses after a transient catch-up failure before it reads the log again.
const RETRY_AFTER: Duration = Duration::from_millis(100);
/// A replica that could not read the end of its log for this long, or ended this long ago, drops what it decoded
/// and ends. It cannot learn of an erasure any more. Its holder follows the database afresh. The time that the host was
/// suspended counts.
const UNREAD_FOR: Duration = Duration::from_secs(600);
/// How long pushed positions may stand for the end of the log before the replica reads the end itself.
const HEAD_READ_EVERY: Duration = Duration::from_secs(60);
const _: () = assert!(fits(UNREAD_FOR.saturating_add(LastSeen::LOOK_EVERY), PlaintextPlace::Follower));
/// A claim a pool node keeps is asked again once this much of its lease has passed.
const CLAIM_RENEW_AFTER: Duration = Duration::from_secs(10);
// Every turn publishes, and a turn waits for at most `LOOK_AGAIN_MOST`: one more turn renews in time.
const _: () = assert!(CLAIM_RENEW_AFTER.as_secs() + 2 * LOOK_AGAIN_MOST / 1_000 < SERVED_CLAIM_LEASE.as_secs());

/// The pauses in milliseconds between two looks for the ledger entry of an erase that the replica folded. In normal operation
/// the writer writes it right after the commit.
const MASKS_AGAIN_FIRST: u64 = 50;
const MASKS_AGAIN_MOST: u64 = 5_000;

/// Immutable snapshot published by the replica to its watchers.
#[derive(Clone)]
pub struct AppliedHead {
    pub position: Lsn,
    pub epoch: WriterEpoch,
    pub head: Option<HeadState>,
    pub fault: Option<Anomaly>,
    opening: Option<AuthenticatedOpening>,
    /// How long this head may be read on the claim kept for its position.
    standing: ServedStanding,
    /// The replica follows no further: nobody writes its log any more, or it could not be read for [`UNREAD_FOR`]. Its head stays readable while its claim stands, and no longer than
    /// [`UNREAD_FOR`] after the last read of the log's end; a newer cut needs the database followed afresh.
    pub ended: bool,
}

impl AppliedHead {
    fn of(follower: &Follower, services: &FollowedServices, ended: bool, standing: ServedStanding) -> Self {
        let head = follower.committed()
            .map(|state| state.capture_basis(services.masked(state.transactions.head())?))
            .transpose();
        let (head, mapping_fault) = match head {
            Ok(head) => (head, None),
            Err(fault) => (None, Some(fault)),
        };
        Self {
            position: follower.position(),
            epoch: follower.epoch(),
            head,
            fault: follower.regressed().cloned().or(mapping_fault),
            opening: AuthenticatedOpening::followed(follower),
            standing,
            ended,
        }
    }

    /// A replica that has no cut to show: what it opened at holds an erase that no mask here hides.
    fn none(epoch: WriterEpoch, ended: bool, standing: ServedStanding) -> Self {
        Self { position: Lsn(0), epoch, head: None, fault: None, opening: None, standing, ended }
    }

    /// This head as a reader may see it now on `clock`: a lapsed claim withdraws the head and its opening, never the
    /// position, the fault or the end the replica reached.
    fn at(mut self, clock: &dyn Monotonic) -> Self {
        if self.standing.lapsed(clock) {
            self.head = None;
            self.opening = None;
        }
        self
    }

    /// What a read that must see `min_cut` gets from this head now on `clock`.
    fn answer_at(&self, min_cut: u64, clock: &dyn Monotonic) -> Answer {
        answer(self.head.is_some(), self.fault.is_some(), self.standing.lapsed(clock), self.cut_position(), min_cut)
    }

    fn into_answer(self, min_cut: u64, clock: &dyn Monotonic) -> Result<HeadState> {
        match self.answer_at(min_cut, clock) {
            Answer::Head => self.head.ok_or_else(replica_unloaded),
            Answer::Faulted => Err(self.fault.ok_or_else(replica_unloaded)?),
            Answer::Unclaimed => Err(claim_lapsed()),
            Answer::Behind => Err(behind(min_cut, self.cut_position())),
        }
    }

    /// The basis position of the applied head; zero before the follower loaded any root or record.
    pub fn cut_position(&self) -> u64 {
        self.head.as_ref().map_or(0, |head| head.applied_version().0)
    }

    /// Whether a read that must see `min_cut` may read this head: it has applied a cut at or above `min_cut`.
    pub fn admits(&self, min_cut: u64) -> bool {
        replica_step::applied_head_admits(self.head.is_some(), self.cut_position(), min_cut)
    }

    /// Live erasure fingerprint of the applied head, when loaded.
    pub fn erasure_fingerprint(&self) -> Option<[u8; 32]> {
        self.head.as_ref().map(HeadState::erasure_fingerprint)
    }
}

async fn wait_for_cut(
    applied: &watch::Receiver<AppliedHead>, min_cut: u64, clock: &dyn Monotonic, until: Tick,
) -> Result<AppliedHead> {
    let mut progress = applied.clone();
    tokio::select! {
        biased;
        reached = progress.wait_for(|state| replica_step::wait_cut_ready(
            state.ended,
            matches!(state.answer_at(min_cut, clock), Answer::Head | Answer::Faulted),
        )) => {
            reached.map(|state| state.clone().at(clock)).map_err(|_| replica_closed())
        }
        () = clock.sleep_until(until) => Ok(applied.borrow().clone().at(clock)),
    }
}

/// The prefix of the log that a replica holds after a read of the log's end.
#[derive(Clone, Copy, Debug)]
pub struct ReplicaProgress {
    pub cut: Basis,
    /// The stream version of the prefix.
    pub position: u64,
    /// Nobody writes the log here any more. The database can go on in another pool, so this prefix is no writer head.
    pub ended: bool,
}

enum ReplicaCommand {
    Progress(oneshot::Sender<Result<ReplicaProgress>>),
    CutEvidence { position: u64, reply: oneshot::Sender<Result<Option<CommittedPacket>>> },
    ReadCutOpening { position: u64, reply: oneshot::Sender<Result<Option<rtdb_writer::cut_evidence::CutOpening>>> },
    Promote(oneshot::Sender<Follower>),
}

/// Active Object driving a single database's passive [`Follower`] over its log.
struct Replica {
    follower: Follower,
    /// Keeps the claims on the positions that the replica serves.
    claims: ClaimKeeper,
    services: Arc<FollowedServices>,
    monotonic: Arc<dyn Monotonic>,
    applied: watch::Sender<AppliedHead>,
    commands: mpsc::Receiver<ReplicaCommand>,
    certified: watch::Receiver<u64>,
    push: Option<PushSubscription>,
    ended: bool,
    next_look: NextLook,
    claimed: Claimed,
    /// Set while the masks lack an erase that the follower folded.
    held_back: Option<HeldBack>,
    /// The last read of the log's end.
    last_seen: LastSeen,
    /// The read that the published head shows. A claim that is refused, or an erase that no mask hides yet, keeps the head
    /// before it, which gets no younger while the follower reads on.
    shown: LastSeen,
}

enum Turn {
    Again,
    /// Every handle is gone.
    Closed,
    Promoted(oneshot::Sender<Follower>),
    /// The published head shows no read of the log's end since [`UNREAD_FOR`].
    Unread,
}

/// When the replica looks at the end of its log without a hint.
#[derive(Clone, Copy)]
enum NextLook {
    /// After a read that reached the end, `pause` milliseconds later.
    Tail { at: Tick, pause: u64 },
    /// After a read that failed. Only a push makes it sooner.
    Retry(Tick),
}

impl NextLook {
    /// The look after a read that reached the end, which moved on if `grew`.
    fn after(self, grew: bool, now: Tick) -> Self {
        let tail = match self {
            Self::Tail { pause, .. } => Some(pause),
            Self::Retry(_) => None,
        };
        let before = follow_step::quiet_pause(tail, grew);
        let pause = next_pause(before, LOOK_AGAIN_FIRST, LOOK_AGAIN_MOST);
        Self::Tail { at: now.saturating_add(Duration::from_millis(pause)), pause }
    }

    fn at(self) -> Tick {
        match self { Self::Tail { at, .. } | Self::Retry(at) => at }
    }
}

/// What a read of the log reached.
enum Reached {
    /// The position that a push named.
    Pushed,
    /// The end of the log.
    End,
}

/// Whether the log that `follower` reads still has a writer. Only an answer of the log says that it has none.
async fn is_written(follower: &Follower) -> bool {
    let observed = follower.log().state(follower.codec().database_id()).await;
    follow_step::writer_may_remain(observed.ok().map(|state| matches!(state, Some(State::Writing(_)))))
}

/// The replica folded an erase that its masks lack. Whether it did follows from the two positions and never from this value,
/// which only says when to read the ledgers again.
#[derive(Clone, Copy)]
struct HeldBack {
    ask_at: Tick,
    /// In milliseconds.
    pause: u64,
}

/// Whether `follower` folded an erase of its own database that the masks of `services` lack.
fn unmasked(follower: &Follower, services: &FollowedServices) -> bool {
    follower.committed().and_then(|state| state.transactions.owed_notice())
        .is_some_and(|owed| !services.masks_own_erase(owed.at()))
}

/// The claim last kept for the replica: the position it covers, how long it stands and when to ask again.
#[derive(Clone, Copy)]
struct Claimed {
    position: Lsn,
    standing: ServedStanding,
    renew_at: Tick,
}

impl Claimed {
    /// Has `claims` keep `position` of `db`, or refuses, and then the position is not served.
    async fn keep(claims: &ClaimKeeper, db: DatabaseId, position: Lsn, clock: &dyn Monotonic) -> Result<Self> {
        let renew_at = clock.now().saturating_add(CLAIM_RENEW_AFTER);
        Ok(Self { position, standing: claims.serve(clock, db, position).await?, renew_at })
    }

    /// Whether this claim still answers for `position`. The process's own ledger judges every publication itself.
    fn covers(&self, position: Lsn, clock: &dyn Monotonic) -> bool {
        replica_step::claimed_covers_position(
            matches!(self.standing, ServedStanding::Asked(_)),
            self.position == position,
            clock.now() < self.renew_at,
            self.standing.lapsed(clock),
        )
    }
}

impl Replica {
    async fn refresh_missing_masks(&self) {
        if let Some(head) = self.follower.head().cloned()
            && let Err(error) = self.services.refresh_masks(&head).await
        {
            tracing::debug!(code = error.code.name, "The replica could not read the erase ledgers; it reads them again shortly");
        }
    }

    /// Whether the folded head may not be shown yet. Asks for the missing ledger entry once its pause is over.
    async fn holds_back(&mut self) -> bool {
        if self.masks_ready() { return false; }
        let due = self.held_back.is_none_or(|held| held.ask_at <= self.monotonic.now());
        // An ended replica shows nothing new, and its holder opens the database afresh.
        if !replica_step::refresh_masks_due(due, self.ended) { return true; }
        self.refresh_missing_masks().await;
        if self.masks_ready() { return false; }
        self.schedule_mask_refresh();
        true
    }

    fn masks_ready(&mut self) -> bool {
        let ready = !unmasked(&self.follower, &self.services);
        if ready { self.held_back = None; }
        ready
    }

    fn schedule_mask_refresh(&mut self) {
        let before = self.held_back.map(|held| held.pause);
        let pause = next_pause(before, MASKS_AGAIN_FIRST, MASKS_AGAIN_MOST);
        if replica_step::mask_backoff_hit_ceiling(pause, before, MASKS_AGAIN_MOST) {
            tracing::warn!("The replica folded an erase whose ledger entry is still missing; it goes on answering at the cut before the erase");
        }
        self.held_back = Some(HeldBack { ask_at: self.monotonic.now().saturating_add(Duration::from_millis(pause)), pause });
    }

    async fn publish_claimed_head(&mut self, snapshot: &mut AppliedHead) -> bool {
        let stands = self.claimed.covers(snapshot.position, self.monotonic.as_ref());
        let follows = replica_step::publish_follows_tail(self.ended, snapshot.fault.is_some());
        match publication(snapshot.position.0, self.claimed.position.0, stands, follows) {
            Publication::Folded => true,
            Publication::Claimed => self.keep_claim(snapshot).await,
            Publication::Unchanged => {
                let (ended, fault) = (self.ended, snapshot.fault.clone());
                self.applied.send_modify(|applied| {
                    applied.ended = ended;
                    applied.fault = fault;
                });
                false
            }
        }
    }

    async fn keep_claim(&mut self, snapshot: &mut AppliedHead) -> bool {
        let db = self.follower.codec().database_id();
        match Claimed::keep(&self.claims, db, snapshot.position, self.monotonic.as_ref()).await {
            Ok(claimed) => {
                self.claimed = claimed;
                snapshot.standing = self.claimed.standing;
                true
            }
            Err(error) => {
                tracing::warn!(code = error.code.name, "The replica's claim could not be kept; it publishes nothing new");
                false
            }
        }
    }

    async fn publish(&mut self) {
        if rtdb_buggify::buggify!("database::stall_read_progress") {
            rtdb_effects::yield_now().await;
        }
        let held_back = self.holds_back().await;
        let mut snapshot = self.publication_candidate(held_back);
        // Once ended the replica serves nothing new and asks for no claim: its holder reopens the database, and the claim
        // it has runs out. The turn that met the end may have folded further first, or a turn before it folded a
        // position whose claim was refused, so the end alone is published over the head the claim covers. Before that, the
        // claim on the unended tail is in a served log before any reader can see the position; a claim that cannot be kept
        // leaves the published head where it was, until its own claim lapses, and the next turn publishes again.
        if snapshot.head.is_some() && !self.publish_claimed_head(&mut snapshot).await {
            return;
        }
        self.shown = replica_step::published_age(held_back, self.shown, self.last_seen);
        drop(self.applied.send_replace(snapshot));
    }

    fn publication_candidate(&self, held_back: bool) -> AppliedHead {
        // A head that is held back leaves the one before it published. Its claim is renewed as for any other head, so readers
        // keep it, but it gets no younger: `shown` stays.
        if held_back {
            let shown = self.applied.borrow().clone();
            AppliedHead { ended: self.ended, fault: self.follower.regressed().cloned(), ..shown }
        } else {
            AppliedHead::of(&self.follower, &self.services, self.ended, self.claimed.standing)
        }
    }

    /// Follows the log until every handle is gone or the replica is promoted: each turn waits for its next
    /// look at the log, a hint or a command, folds the log to its end and publishes the result. A transient failure keeps
    /// the safe prefix and pauses before the next read; a regression latches and stops the following, never the
    /// commands.
    async fn run(mut self) {
        let clock = Arc::clone(&self.monotonic);
        loop {
            let shown = self.shown;
            // Before the turn, so neither a queue of commands nor a read that hangs keeps the rows past their time.
            let turn = tokio::select! {
                biased;
                () = shown.over(clock.as_ref()) => Turn::Unread,
                turn = self.turn() => turn,
            };
            match turn {
                Turn::Again => {}
                Turn::Closed => return,
                Turn::Promoted(reply) => {
                    let _ = reply.send(self.follower);
                    return;
                }
                Turn::Unread => {
                    self.let_go();
                    return;
                }
            }
        }
    }

    /// Ends the task with the rows it owns. A reader that asks again finds an ended replica without a head, and its
    /// holder follows the database afresh.
    fn let_go(self) {
        if !self.ended {
            tracing::warn!("For ten minutes the replica could not read its log, keep a claim on what it read, or hide the rows of an erase; it drops its rows and follows no further");
        }
        self.applied.send_modify(|applied| {
            applied.ended = true;
            applied.head = None;
            applied.opening = None;
        });
    }

    async fn turn(&mut self) -> Turn {
        let applied = self.follower.position();
        let (looker, look_at) = (Arc::clone(&self.monotonic), self.next_look.at());
        let (clock, ask_at) = (Arc::clone(&self.monotonic), self.held_back.map(|held| held.ask_at));
        let wake = replica_step::wakeups(
            self.follower.regressed().is_some(), self.ended, matches!(self.next_look, NextLook::Tail { .. }),
            self.push.is_some(), ask_at.is_some(),
        );
        let masks_due = async move {
            match ask_at {
                Some(at) => clock.sleep_until(at).await,
                None => std::future::pending().await,
            }
        };
        // Only a push can ask for one position. Every other wakeup asks for the end of the log.
        let target = tokio::select! {
            biased;
            command = self.commands.recv() => match command {
                None => return Turn::Closed,
                Some(ReplicaCommand::Promote(reply)) => return Turn::Promoted(reply),
                Some(ReplicaCommand::Progress(reply)) => {
                    let result = self.progress().await;
                    self.publish().await;
                    let _ = reply.send(result);
                    return Turn::Again;
                }
                Some(ReplicaCommand::CutEvidence { position, reply }) => {
                    let result = self.services.archive.follower_cut_evidence(&self.follower, position).await;
                    let _ = reply.send(result);
                    return Turn::Again;
                }
                Some(ReplicaCommand::ReadCutOpening { position, reply }) => {
                    let result = self.services.archive.follower_read_cut_opening(&self.follower, position).await;
                    let _ = reply.send(result);
                    return Turn::Again;
                }
            },
            changed = self.certified.changed(), if wake.certified => {
                if changed.is_err() { return Turn::Closed; }
                let position = *self.certified.borrow_and_update();
                // A read index is a basis, not a position of the log.
                if self.applied.borrow().admits(position) { return Turn::Again; }
                None
            }
            push_event = recv_push(&mut self.push), if wake.push => {
                match push_event {
                    PushRecv::Batch(batch) => match batch.verdict(self.follower.codec().database_id(), applied) {
                        PushVerdict::TargetFetch { lsn } => Some(lsn),
                        PushVerdict::AlreadyApplied => return Turn::Again,
                        PushVerdict::Foreign => {
                            tracing::debug!("Ignored a push notification of another database");
                            return Turn::Again;
                        }
                    },
                    PushRecv::Lagged { skipped } => {
                        tracing::debug!(skipped, "Replica push stream lagged; reading the log to its end");
                        None
                    }
                    PushRecv::Closed => {
                        self.push = None;
                        return Turn::Again;
                    }
                }
            }
            () = masks_due, if wake.masks => {
                self.publish().await;
                return Turn::Again;
            }
            () = looker.sleep_until(look_at), if wake.look => None,
        };
        let read = self.catch_up(target).await;
        // A read up to a pushed position says nothing of the end of the log.
        let written = matches!(read, Ok(Reached::Pushed)) || is_written(&self.follower).await;
        let now = self.monotonic.now();
        match turn_end(written, read.is_err(), self.follower.regressed().is_some()) {
            TurnEnd::Follows => self.next_look = self.next_look.after(self.follower.position() > applied, now),
            TurnEnd::Faulted => {}
            TurnEnd::Ends => self.ended = true,
            TurnEnd::ReadsAgain => {
                if let Err(error) = &read {
                    tracing::debug!(code = error.code.name, "The replica could not read its log; it reads again shortly");
                }
                self.next_look = NextLook::Retry(now.saturating_add(RETRY_AFTER));
            }
        }
        self.publish().await;
        Turn::Again
    }

    async fn catch_up(&mut self, target: Option<Lsn>) -> Result<Reached> {
        let started = HeldSince::now(self.monotonic.as_ref());
        // A fetch up to a pushed position says nothing of what the log holds past it, such as a later erase.
        if let Some(lsn) = target.filter(|_| self.last_seen.within(HEAD_READ_EVERY, self.monotonic.as_ref())) {
            if self.fetch_pushed(lsn).await? {
                return Ok(Reached::Pushed);
            }
        }
        self.follower.catch_up_head().await.map(drop)?;
        self.last_seen.saw(started);
        Ok(Reached::End)
    }

    async fn fetch_pushed(&mut self, lsn: Lsn) -> Result<bool> {
        if rtdb_buggify::buggify!("database::delay_target_fetch") {
            rtdb_effects::yield_now().await;
        }
        let read = self.follower.catch_up_to(lsn).await.map(drop);
        replica_step::pushed_step(read, self.follower.regressed().is_some())
    }

    /// Catches up to the log head now and answers the prefix the follower holds then, which is the writer's head unless the
    /// replica ended. A log that nobody writes still answers, also where this pool can read it no more.
    async fn progress(&mut self) -> Result<ReplicaProgress> {
        let started = HeldSince::now(self.monotonic.as_ref());
        let read = self.follower.catch_up_head().await.map(drop);
        let ended = self.ended || !is_written(&self.follower).await;
        match replica_step::progress_read(read, ended, self.follower.regressed().is_some(), self.follower.committed().is_some())? {
            replica_step::ProgressRead::Fresh => self.last_seen.saw(started),
            replica_step::ProgressRead::Retained => {}
        }
        let committed = self.follower.committed().ok_or_else(replica_closed)?;
        let cut = committed.transactions.head().cut();
        let position = committed.stream.version(committed.head)?.0;
        Ok(ReplicaProgress { cut: cut.basis, position, ended })
    }
}

fn advance_hint(hints: &watch::Sender<u64>, position: u64) {
    hints.send_if_modified(|highest| {
        if !replica_step::hint_should_advance(position, *highest) { return false; }
        *highest = position;
        true
    });
}

/// Passive handle to a running replica Active Object; the replica ends when its last handle drops.
#[derive(Clone)]
pub struct ReplicaHandle {
    commands: mpsc::Sender<ReplicaCommand>,
    certified: watch::Sender<u64>,
    applied: watch::Receiver<AppliedHead>,
    services: Arc<FollowedServices>,
    monotonic: Arc<dyn Monotonic>,
    _task: Arc<AbortOnDropHandle<()>>,
}

impl ReplicaHandle {
    /// Spawns a replica Active Object owning the seed's follower, masking every head it publishes with the
    /// database's erase ledgers, and starts it following the log. Refuses when the seed's position cannot be claimed.
    pub async fn spawn(seed: FollowerSeed, claims: ClaimKeeper, monotonic: Arc<dyn Monotonic>) -> Result<Self> {
        Self::spawn_inner(seed, claims, monotonic, None).await
    }

    /// Spawns a push-tailing replica Active Object that wakes on the committed batch notifications from `push` and reads the
    /// log through each at once. On `Lagged` it reads the log to its end, and once `push` closes it looks as any other does.
    pub async fn spawn_with_push(
        seed: FollowerSeed, claims: ClaimKeeper, monotonic: Arc<dyn Monotonic>, push: PushSubscription,
    ) -> Result<Self> {
        Self::spawn_inner(seed, claims, monotonic, Some(push)).await
    }

    async fn spawn_inner(
        seed: FollowerSeed, claims: ClaimKeeper, monotonic: Arc<dyn Monotonic>, push: Option<PushSubscription>,
    ) -> Result<Self> {
        let FollowerSeed { follower, services } = seed;
        let ended = !is_written(&follower).await;
        let last_seen = LastSeen::new(HeldSince::now(monotonic.as_ref()), UNREAD_FOR, PlaintextPlace::Follower);
        let claimed = Claimed::keep(&claims, follower.codec().database_id(), follower.position(), monotonic.as_ref()).await?;
        let held_back = unmasked(&follower, &services).then(|| HeldBack { ask_at: monotonic.now(), pause: MASKS_AGAIN_FIRST });
        let initial = if held_back.is_some() {
            AppliedHead::none(follower.epoch(), ended, claimed.standing)
        } else {
            AppliedHead::of(&follower, &services, ended, claimed.standing)
        };
        let (applied_tx, applied_rx) = watch::channel(initial);
        let (commands_tx, commands_rx) = mpsc::channel(REPLICA_CAPACITY);
        let (certified, hints) = watch::channel(0);
        let replica = Replica {
            follower,
            claims,
            services: Arc::clone(&services),
            monotonic: Arc::clone(&monotonic),
            applied: applied_tx,
            commands: commands_rx,
            certified: hints,
            push,
            ended,
            next_look: NextLook::Tail { at: monotonic.now(), pause: LOOK_AGAIN_FIRST },
            claimed,
            held_back,
            last_seen,
            shown: last_seen,
        };
        let task = rtdb_effects::task::spawn(replica.run());
        Ok(Self {
            commands: commands_tx,
            certified,
            applied: applied_rx,
            services,
            monotonic,
            _task: Arc::new(AbortOnDropHandle::new(task)),
        })
    }

    /// Coalesce writer pushes on this handle only. A replacement starts with an
    /// empty high-water mark. The next look at the log still repairs missed hints.
    pub(crate) fn push_certified(&self, position: u64) {
        if !self.applied.borrow().admits(position) {
            advance_hint(&self.certified, position);
        }
    }

    /// Lock-free snapshot of the replica's latest published [`AppliedHead`], without its head once its claim lapsed.
    pub fn applied(&self) -> AppliedHead {
        let applied = self.applied.borrow().clone();
        applied.at(self.monotonic.as_ref())
    }

    pub(crate) fn runtime_opening(&self) -> Result<AuthenticatedOpening> {
        let applied = self.applied();
        if let Some(fault) = applied.fault {
            return Err(fault);
        }
        applied.opening.ok_or_else(|| withheld(applied.standing, self.monotonic.as_ref()))
    }

    /// The replica's applied head now, refused with its sticky fault once it latched one.
    pub fn head(&self) -> Result<HeadState> {
        let applied = self.applied();
        if let Some(fault) = applied.fault {
            return Err(fault);
        }
        applied.head.ok_or_else(|| withheld(applied.standing, self.monotonic.as_ref()))
    }

    /// The applied head a read that must see `min_cut` reads: the replica's head once it has applied `min_cut`,
    /// waiting for it until `until`. Refused `rtdb/basis-ahead` when the replica has not applied `min_cut` by then, at
    /// once when it ended below `min_cut`, `rtdb/follower-unavailable` while its claim is lapsed, and with the replica's sticky fault once it latched one; never a head below
    /// `min_cut`.
    pub async fn admitted(&self, min_cut: u64, until: Tick) -> Result<HeadState> {
        let state = wait_for_cut(&self.applied, min_cut, self.monotonic.as_ref(), until).await?;
        state.into_answer(min_cut, self.monotonic.as_ref())
    }

    pub(crate) fn watch_head(&self) -> watch::Receiver<AppliedHead> {
        self.applied.clone()
    }

    /// Asks the replica to catch up to the log head now, and answers the prefix that it holds then. It says
    /// nothing of the published head, which stays below that basis while no claim on it can be kept or an erase in it has no
    /// mask yet.
    pub async fn progress(&self) -> Result<ReplicaProgress> {
        let (tx, rx) = oneshot::channel();
        if rtdb_buggify::buggify!("database::delay_progress_request") {
            rtdb_effects::yield_now().await;
        }
        self.commands.send(ReplicaCommand::Progress(tx)).await.map_err(|_| replica_closed())?;
        rx.await.map_err(|_| replica_closed())?
    }

    /// The packet that holds the frame of a cut already applied by this follower replica.
    pub async fn cut_evidence(&self, position: u64) -> Result<Option<CommittedPacket>> {
        let (tx, rx) = oneshot::channel();
        self.commands.send(ReplicaCommand::CutEvidence { position, reply: tx }).await.map_err(|_| replica_closed())?;
        rx.await.map_err(|_| replica_closed())?
    }

    /// Opens a cut already applied by this follower replica for an evidenced read.
    pub async fn read_cut_opening(&self, position: u64) -> Result<Option<rtdb_writer::cut_evidence::CutOpening>> {
        let (tx, rx) = oneshot::channel();
        self.commands.send(ReplicaCommand::ReadCutOpening { position, reply: tx }).await.map_err(|_| replica_closed())?;
        rx.await.map_err(|_| replica_closed())?
    }

    /// Stops the replica task cleanly and moves its [`Follower`] out by value for promotion into a writer.
    pub async fn promote(self) -> Result<Follower> {
        let (tx, rx) = oneshot::channel();
        self.commands.send(ReplicaCommand::Promote(tx)).await.map_err(|_| replica_closed())?;
        rx.await.map_err(|_| replica_closed())
    }
}

async fn recv_push(push: &mut Option<PushSubscription>) -> PushRecv {
    match push.as_mut() {
        Some(sub) => match sub.recv().await {
            PushRecv::Batch(first) => sub.try_coalesce_after(first),
            event @ (PushRecv::Lagged { .. } | PushRecv::Closed) => event,
        },
        None => std::future::pending().await,
    }
}

pub(crate) fn replica_closed() -> Anomaly {
    Anomaly::from_code(crate::errors::REPLICA_CLOSED, "The replica task ended")
}

fn replica_unloaded() -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::FOLLOWER_UNAVAILABLE, "The follower has not loaded its database yet")
}

/// The head's claim ran out: a pool node may keep it again on a later turn.
fn claim_lapsed() -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::FOLLOWER_UNAVAILABLE, "No node of the pool keeps the follower's claim now")
}

fn withheld(standing: ServedStanding, clock: &dyn Monotonic) -> Anomaly {
    if standing.lapsed(clock) { claim_lapsed() } else { replica_unloaded() }
}

fn behind(min_cut: u64, applied: u64) -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::BASIS_AHEAD, "The follower has not applied the cut the read must see")
        .with_context("min-cut", min_cut.into())
        .with_context("applied", applied.into())
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, future::ready};

    use futures::FutureExt;

    use super::*;
    use crate::read_progress::{AppliedProgress, READ_CUT_WAIT, ReadCutProgress};

    #[test]
    fn concurrent_certificates_coalesce_without_replaying_an_older_prefix() {
        let (hints, mut receiver) = watch::channel(0);
        for position in [40, 42, 41] { advance_hint(&hints, position); }
        assert_eq!(*receiver.borrow_and_update(), 42);
        advance_hint(&hints, 42);
        assert!(!receiver.has_changed().unwrap());
        advance_hint(&hints, 43);
        assert!(receiver.has_changed().unwrap());
    }

    fn applied(position: u64, ended: bool) -> AppliedHead {
        AppliedHead {
            position: Lsn(position),
            epoch: WriterEpoch(1),
            head: None,
            fault: None,
            opening: None,
            standing: ServedStanding::Kept,
            ended,
        }
    }

    #[test]
    fn a_pool_nodes_claim_is_asked_again_before_it_lapses_and_for_every_new_position() {
        /// The ticks passed since the claim was asked for, and the suspend on top of them.
        struct After(Tick, Duration, Duration);
        impl Monotonic for After {
            fn now(&self) -> Tick { self.0 + self.1 }
            fn sleep_until(&self, _: Tick) -> bijection_effects::Pause<'_> { Box::pin(std::future::pending()) }
            fn yield_now(&self) -> bijection_effects::Pause<'_> { Box::pin(std::future::ready(())) }
            fn cooperate(&self) -> bijection_effects::Pause<'_> { self.yield_now() }
            fn through_suspend(&self) -> Option<Duration> { Some(self.1 + self.2) }
        }

        let start = rtdb_effects::system::monotonic().now();
        let after = |ticks, suspended| After(start, ticks, suspended);
        let asked = after(Duration::ZERO, Duration::ZERO);
        let kept = Claimed {
            position: Lsn(4), standing: ServedStanding::Asked(HeldSince::now(&asked)), renew_at: start + CLAIM_RENEW_AFTER,
        };
        assert!(kept.covers(Lsn(4), &asked));
        assert!(!kept.covers(Lsn(5), &asked));
        let renewing = after(CLAIM_RENEW_AFTER, Duration::ZERO);
        assert!(!kept.covers(Lsn(4), &renewing));
        assert!(!kept.standing.lapsed(&renewing));
        let lapsed = after(SERVED_CLAIM_LEASE, Duration::ZERO);
        assert!(kept.standing.lapsed(&lapsed));
        let woken = after(Duration::ZERO, SERVED_CLAIM_LEASE);
        assert!(kept.standing.lapsed(&woken) && !kept.covers(Lsn(4), &woken), "a suspend ends the claim though no tick passed");
        let own = Claimed { standing: ServedStanding::Kept, ..kept };
        assert!(!own.covers(Lsn(4), &asked), "the process's own ledger judges every publication");
        assert!(!own.standing.lapsed(&woken));
    }

    #[tokio::test(start_paused = true)]
    async fn a_final_replica_publication_wakes_only_eligible_waiters_at_closure_and_deadline() {
        let clock = rtdb_effects::system::monotonic();
        for last in [None, Some((0, false)), Some((1, false)), Some((0, true)), Some((1, true))] {
            let (head, watch) = watch::channel(applied(0, false));
            let until = clock.now() + READ_CUT_WAIT;
            let mut waiting = Box::pin(wait_for_cut(&watch, 1, clock.as_ref(), until));
            let mut feed = AppliedProgress::follow(clock.clone(), watch.clone());
            let mut page = Box::pin(feed.changed(until));
            let mut projected = ReadCutProgress::Replica(watch.clone());
            let attempts = Cell::new(0);
            let mut admit = Box::pin(projected.admit(clock.as_ref(), READ_CUT_WAIT, || {
                attempts.set(attempts.get() + 1);
                ready(Err::<(), _>(behind(1, 0)))
            }));
            assert!(futures::poll!(&mut waiting).is_pending());
            assert!(futures::poll!(&mut page).is_pending());
            assert!(futures::poll!(&mut admit).is_pending());
            assert_eq!(attempts.get(), 1);

            clock.sleep_until(until).await;
            assert!(clock.now() >= until);
            if let Some((position, ended)) = last {
                head.send_replace(applied(position, ended));
            }
            drop(head);

            let cut = waiting.await.map(|state| (state.position.0, state.ended)).map_err(|error| error.code);
            assert_eq!(cut, last.filter(|(_, ended)| *ended).ok_or(crate::errors::REPLICA_CLOSED), "{last:?}");
            let progress = page.await.map_err(|error| error.code);
            let changed = last.is_some_and(|update| update != (0, false));
            assert_eq!(progress, changed.then_some(()).ok_or(crate::errors::REPLICA_CLOSED), "{last:?}");
            let refusal = admit.await.unwrap_err();
            assert_eq!(refusal.code, if last.is_some() { behind(1, 0).code } else { crate::errors::REPLICA_CLOSED }, "{last:?}");
            assert_eq!(attempts.get(), if last.is_some() { 2 } else { 1 }, "{last:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_projected_statement_rechecks_its_cut_only_after_replica_progress() {
        let clock = rtdb_effects::system::monotonic();
        let (head, watch) = watch::channel(applied(0, false));
        let mut progress = ReadCutProgress::Replica(watch);
        let attempts = Cell::new(0);
        let projected = Cell::new(0);
        let mut admit = Box::pin(progress.admit(clock.as_ref(), READ_CUT_WAIT, || {
            attempts.set(attempts.get() + 1);
            let visible = projected.get();
            ready(if visible < 1 { Err(behind(1, visible)) } else { Ok(visible) })
        }));

        assert!(futures::poll!(&mut admit).is_pending());
        assert!(futures::poll!(&mut admit).is_pending());
        assert_eq!(attempts.get(), 1);

        head.send_replace(applied(1, false));
        assert!(futures::poll!(&mut admit).is_pending());
        assert_eq!(attempts.get(), 2);

        projected.set(1);
        head.send_replace(applied(2, false));
        assert_eq!(admit.await.unwrap(), 1);
        assert_eq!(attempts.get(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn a_projected_statement_keeps_its_original_deadline_across_progress() {
        let clock = rtdb_effects::system::monotonic();
        let started = clock.now();
        let (head, watch) = watch::channel(applied(0, false));
        let mut progress = ReadCutProgress::Replica(watch);
        let attempts = Cell::new(0);
        let mut admit = Box::pin(progress.admit(clock.as_ref(), READ_CUT_WAIT, || {
            attempts.set(attempts.get() + 1);
            ready(Err::<(), _>(behind(1, 0)))
        }));
        assert!(futures::poll!(&mut admit).is_pending());

        let last_second = Duration::from_secs(1);
        tokio::time::advance(READ_CUT_WAIT - last_second).await;
        head.send_replace(applied(1, false));
        assert!(futures::poll!(&mut admit).is_pending());
        assert_eq!(attempts.get(), 2);

        let error = admit.await.unwrap_err();
        assert_eq!(error.code, behind(1, 0).code);
        assert_eq!(attempts.get(), 3);
        assert!(clock.now().saturating_duration_since(started) < READ_CUT_WAIT + last_second);
    }

    #[test]
    fn replica_progress_expires_on_its_injected_clock() {
        use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
        let runtime = DeterministicEffects::new(Seed(9), FaultPlan::empty()).unwrap();
        let clock = runtime.effects().monotonic().clone();
        runtime.block_on(async {
            let (_head, watch) = watch::channel(applied(1, false));
            let mut progress = AppliedProgress::follow(clock.clone(), watch);
            let deadline = clock.now().saturating_add(READ_CUT_WAIT);
            progress.changed(deadline).await.unwrap();
            assert!(clock.now() >= deadline);
        });
    }

    #[tokio::test(start_paused = true)]
    async fn a_feed_waits_for_what_the_replica_publishes_and_not_for_what_the_log_holds() {
        let (head, watch) = watch::channel(applied(1, false));
        let clock = rtdb_effects::system::monotonic();
        let mut progress = AppliedProgress::follow(clock.clone(), watch);
        progress.mark_seen();
        let until = clock.now() + READ_CUT_WAIT;
        let mut waiting = Box::pin(progress.changed(until));
        assert!(futures::poll!(&mut waiting).is_pending());
        head.send_replace(applied(1, false));
        assert!(futures::poll!(&mut waiting).is_pending(), "a turn that published the same position is no progress");
        head.send_replace(applied(2, false));
        waiting.await.unwrap();
        progress.mark_seen();
        head.send_replace(applied(2, true));
        drop(head);
        progress.changed(until).now_or_never().expect("the end of the replica wakes the feed").unwrap();
        progress.mark_seen();
        assert_eq!(progress.changed(until).now_or_never().unwrap().unwrap_err().code, crate::errors::REPLICA_CLOSED);
    }

    #[tokio::test(start_paused = true)]
    async fn after_peer_cancellation_a_page_observes_end_once_and_keeps_its_deadline() {
        use rtdb_adapter_feeds::feeds::{ChangeImages, ChangeOrder, ChangePage, Changes};
        use rtdb_query::changes::Interval;
        use tokio_util::sync::CancellationToken;

        let (head, watch) = watch::channel(applied(1, false));
        let clock = rtdb_effects::system::monotonic();
        let peer = AppliedProgress::follow(clock.clone(), watch.clone());
        let progress = AppliedProgress::follow(clock.clone(), watch);
        let after = Basis::new([1; 16], 1);
        let request = Changes {
            tables: Default::default(), after: Some(after), until: None,
            order: ChangeOrder::Ascending, images: ChangeImages::Both, limit: 1, wait: READ_CUT_WAIT,
        };
        let empty = |position| ready(Ok(ChangePage {
            restored: None, groups: Vec::new(), through: Basis::new([1; 16], position),
            coverage: Interval::new(1, None, position, position, false).unwrap().page(None),
        }));
        let parent = CancellationToken::new();
        let peer_reads = Cell::new(0_usize);
        let mut other = Box::pin(request.poll_attachment(ready(peer), || clock.now(), &parent, crate::delivery::interrupted, || {
            let published = head.borrow();
            let position = published.position.0;
            let expected = [(1, false), (3, false), (3, true), (3, true)];
            assert_eq!(expected.get(peer_reads.get()), Some(&(position, published.ended)));
            peer_reads.set(peer_reads.get() + 1);
            empty(position)
        }));
        let started = clock.now();
        assert!(futures::poll!(&mut other).is_pending());
        assert_eq!(peer_reads.get(), 1);
        let last_second = Duration::from_secs(1);
        tokio::time::advance(READ_CUT_WAIT - last_second).await;

        let cancel = parent.child_token();
        let reads = Cell::new(0_usize);
        let mut waiting = Box::pin(request.poll_attachment(ready(progress), || clock.now(), &cancel, crate::delivery::interrupted, || {
            let position = head.borrow().position.0;
            assert_eq!([1, 3].get(reads.get()), Some(&position));
            reads.set(reads.get() + 1);
            if position == 1 {
                head.send_replace(applied(2, false));
                head.send_replace(applied(3, false));
            }
            empty(position)
        }));
        assert!(futures::poll!(&mut waiting).is_pending());
        assert_eq!(reads.get(), 2);
        assert_eq!(head.receiver_count(), 2);

        cancel.cancel();
        let error = waiting.as_mut().now_or_never().expect("cancellation must end the wait immediately")
            .err().expect("the page was cancelled");
        assert_eq!(error.code, crate::errors::REQUEST_CANCELLED);
        assert_eq!(reads.get(), 2);
        assert_eq!(head.receiver_count(), 1);

        assert!(futures::poll!(&mut other).is_pending());
        assert_eq!(peer_reads.get(), 2);
        head.send_replace(applied(3, true));
        assert!(futures::poll!(&mut other).is_pending());
        assert_eq!(peer_reads.get(), 3);
        head.send_replace(applied(3, true));
        assert!(futures::poll!(&mut other).is_pending());
        assert_eq!(peer_reads.get(), 3);
        let page = tokio::time::timeout(last_second * 2, other).await
            .expect("progress must not restart the original wait").unwrap();
        assert!(clock.now().saturating_duration_since(started) >= READ_CUT_WAIT);
        assert_eq!(page.through, Basis::new([1; 16], 3));
        assert_eq!(peer_reads.get(), 4);
        assert!(head.is_closed());
    }

    #[tokio::test(start_paused = true)]
    async fn an_ended_replica_refuses_an_unapplied_statement_cut_without_waiting() {
        let clock = rtdb_effects::system::monotonic();
        let (head, watch) = watch::channel(applied(0, false));
        let mut progress = ReadCutProgress::Replica(watch);
        let mut admit = Box::pin(progress.admit(clock.as_ref(), READ_CUT_WAIT, || ready(Err::<(), _>(behind(1, 0)))));
        assert!(futures::poll!(&mut admit).is_pending());

        head.send_replace(applied(0, true));
        let error = (&mut admit).now_or_never().unwrap().unwrap_err();
        assert_eq!(error.code, behind(1, 0).code);
    }

    fn push_notification(db: DatabaseId, lsn: u64) -> PushBatchNotification {
        PushBatchNotification::fixture(Basis::new(db.0, lsn), Lsn(lsn))
    }

    #[test]
    fn a_push_of_another_database_is_ignored_and_one_ahead_is_fetched() {
        let db = DatabaseId::from_log_number(7);
        let pushed = push_notification(db, 10);
        assert_eq!(pushed.verdict(db, Lsn(5)), PushVerdict::TargetFetch { lsn: Lsn(10) });
        assert_eq!(pushed.verdict(db, Lsn(10)), PushVerdict::AlreadyApplied);
        assert_eq!(pushed.verdict(DatabaseId::from_log_number(8), Lsn(5)), PushVerdict::Foreign);
    }

    #[test]
    fn the_looks_at_a_quiet_log_grow_apart_and_a_new_record_brings_them_together() {
        let now = rtdb_effects::system::monotonic().now();
        let mut look = NextLook::Retry(now).after(false, now);
        for pause in [50, 100, 200, 400, 800, 1_000, 1_000] {
            assert_eq!(look.at(), now + Duration::from_millis(pause));
            look = look.after(false, now);
        }
        assert_eq!(look.after(true, now).at(), now + Duration::from_millis(LOOK_AGAIN_FIRST));
    }

    #[tokio::test]
    async fn slow_subscriber_never_blocks_publisher_and_surfaces_lagged_fallback() {
        let db = DatabaseId::from_log_number(42);
        let feed = ReplicaPushFeed::new(4);
        let mut fast = feed.subscribe();
        let mut stalled = feed.subscribe();

        for lsn in 1..=20 {
            assert_eq!(feed.publish(push_notification(db, lsn)), PublishOutcome::Delivered(2));
            assert_eq!(fast.recv().await, PushRecv::Batch(push_notification(db, lsn)));
        }
        assert_eq!(feed.published_count(), 20);

        match stalled.recv().await {
            PushRecv::Lagged { skipped } => assert!(skipped >= 16, "expected >=16 skipped, got {skipped}"),
            other => panic!("expected Lagged, got {other:?}"),
        }
        assert_eq!(stalled.recv().await, PushRecv::Batch(push_notification(db, 17)));
        drop(stalled);
        assert_eq!(feed.publish(push_notification(db, 21)), PublishOutcome::Delivered(1));
        assert_eq!(fast.recv().await, PushRecv::Batch(push_notification(db, 21)));
    }

    #[tokio::test]
    async fn burst_notifications_coalesce_to_highest_lsn() {
        let db = DatabaseId::from_log_number(99);
        let feed = ReplicaPushFeed::new(16);
        let mut sub = feed.subscribe();

        for lsn in 1..=6 {
            feed.publish(push_notification(db, lsn));
        }
        let PushRecv::Batch(first) = sub.recv().await else { panic!("expected first batch") };
        assert_eq!(first.lsn(), Lsn(1));
        assert_eq!(sub.try_coalesce_after(first), PushRecv::Batch(push_notification(db, 6)));
    }

    #[tokio::test]
    async fn a_lag_wakes_replay_before_the_retained_burst_and_close() {
        let db = DatabaseId::from_log_number(42);
        let feed = ReplicaPushFeed::new(2);
        let mut push = Some(feed.subscribe());
        for lsn in [1, 4, 3] {
            feed.publish(push_notification(db, lsn));
        }
        drop(feed);

        assert_eq!(recv_push(&mut push).await, PushRecv::Lagged { skipped: 1 });
        assert_eq!(recv_push(&mut push).await, PushRecv::Batch(push_notification(db, 4)));
        assert_eq!(recv_push(&mut push).await, PushRecv::Closed);
    }

    #[test]
    fn applied_head_without_loaded_state_reports_no_erasure_fingerprint() {
        let empty = applied(0, false);
        assert_eq!(empty.erasure_fingerprint(), None);
    }
}


pub(crate) struct FollowedRead {
    pub(crate) replica: ReplicaHandle,
}

impl FollowedRead {
    fn head(&self) -> Result<HeadState> {
        let applied = self.replica.applied();
        if let Some(fault) = applied.fault {
            return Err(fault);
        }
        let opening = applied.opening.ok_or_else(replica_unloaded)?;
        if opening.admits_placed_family() {
            return Err(Anomaly::from_code(public::GENERATION_ENDED.code(),
                "The follower's catalog no longer admits the Home runtime"));
        }
        applied.head.ok_or_else(replica_unloaded)
    }
}

#[async_trait::async_trait]
impl ReadPipeline for FollowedRead {
    async fn applied_frontier(&self) -> Result<rtdb_fold_contract::head::AppliedFrontier> { Ok(self.head()?.frontier()) }
}
