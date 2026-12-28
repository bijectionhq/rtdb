//! The `Replica` Active Object of a followed database, outside `rtdb-writer` (Pass E §3.4 Item 7, X6).
//!
//! A replica owns its database's passive [`rtdb_tx::follower::Follower`] on its own task and drives it itself: it waits
//! on the database's log for a record past the position it applied, folds the log through it, and publishes the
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
//! A replica follows the one writer segment its read-only seat was opened on. Once a successor writer fences that
//! segment, or when it was opened on a parked database whose head names no segment, it follows no further and
//! publishes that it [ended](AppliedHead::ended): its holder opens the database afresh for the next read.
//!
//! Until that segment's end is recorded the replica reads an unended tail: it counts keepers' answers without any loss
//! certificate, so a position it serves may rest on a store a later declared loss revokes (residual R-04a of X-4). Each
//! position it publishes from the segment is first kept as a served claim in a served log ([`rtdb_log::served`]), which
//! outlives the replica and the process: a pool member's own, or, for a follower process, which writes nothing, that of a
//! node of its pool. A pool node's answer lasts [`SERVED_CLAIM_LEASE`]; each turn asks again well before it ends, and a
//! head whose claim lapsed is read no more until it is kept again. Once fenced, the replica reads the head, and every
//! checked head read settles the claims, raising one incident for each a declared loss revokes.
//!
//! On promotion, [`ReplicaHandle::promote`] ends the replica task and returns the `Follower` by value so the lifecycle
//! Active Object can pass it into `Writer::open`. Dropping every handle ends the task.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod answer;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod follow_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod quorum_proof;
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

use rtdb_log::physical::SegmentId;
use bijection_effects::{Monotonic, Tick};
use rtdb_effects::HeldSince;
use rtdb_domain::plaintext_hold::{PlaintextPlace, fits};

mod last_seen;
use last_seen::LastSeen;
use rtdb_fold_persisted::head::HeadState;
use rtdb_log::{
    sealed_frame::SealedFrame,
    segment_log::{Observed, SegmentLog},
    served::{SERVED_CLAIM_LEASE, ServedStanding},
};
use rtdb_tx::follower::Follower;
use rtdb_storage_encoding::coord::{Cut as Basis, DatabaseId, Lsn, WriterEpoch};
use rtdb_value::error::{Anomaly, ConflictKind, Kind, Result};
use rtdb_writer::{
    FollowerSeed,
    runtime::{AuthenticatedOpening, FloorFrameRead, FollowedServices, ReadPipeline, VerifiedFloorFrames},
};
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio_util::task::AbortOnDropHandle;

use self::answer::{Answer, answer};
use self::follow_step::{Notice, ReadFailure, TurnEnd, next_pause, notice, turn_end};
use self::publication::{Publication, publication};

/// Default bounded capacity of one database's push-tail ring before a stalled subscriber observes `Lagged`.
pub const DEFAULT_PUSH_FEED_CAPACITY: usize = 256;

/// Durable Logkeeper quorum reference authenticating a committed batch notification.
///
/// A follower never mutates state directly from a push payload: it validates these quorum and frame
/// invariants before triggering an immediate targeted Logkeeper fetch through the notified LSN.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuorumProofRef {
    segment_id: SegmentId,
    writer_epoch: WriterEpoch,
    frame_digest: [u8; 32],
    quorum_acks: u16,
}

impl QuorumProofRef {
    /// Builds a quorum reference after verifying non-zero writer epoch, commitment digest, and quorum acks.
    pub fn verified(
        segment_id: SegmentId,
        writer_epoch: WriterEpoch,
        frame_digest: [u8; 32],
        quorum_acks: u16,
    ) -> Result<Self> {
        let proof = Self { segment_id, writer_epoch, frame_digest, quorum_acks };
        if !proof.is_well_formed() {
            return Err(Anomaly::from_code(
                crate::errors::FOLLOWER_PROGRESS_UNAVAILABLE,
                "A push notification requires a non-zero writer epoch, sealed frame digest, and quorum acknowledgments",
            ));
        }
        Ok(proof)
    }

    /// Builds a quorum reference by cryptographically verifying a Logkeeper [`SealedFrame`] first.
    pub fn from_sealed_frame(
        segment_id: SegmentId,
        writer_epoch: WriterEpoch,
        frame: &SealedFrame,
        quorum_acks: u16,
    ) -> Result<Self> {
        frame.verify()?;
        Self::verified(segment_id, writer_epoch, frame.digest(), quorum_acks)
    }

    pub fn segment_id(&self) -> SegmentId { self.segment_id }
    pub fn writer_epoch(&self) -> WriterEpoch { self.writer_epoch }
    pub fn frame_digest(&self) -> [u8; 32] { self.frame_digest }
    pub fn quorum_acks(&self) -> u16 { self.quorum_acks }

    /// Whether this proof carries a non-zero epoch, non-zero commitment digest, and at least one quorum ack.
    pub fn is_well_formed(&self) -> bool {
        quorum_proof::is_well_formed(self.writer_epoch.0, self.quorum_acks, self.frame_digest)
    }
}

/// Reason a follower rejected an incoming push notification without touching its applied state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PushRejection {
    DatabaseMismatch,
    CutDatabaseMismatch,
    ZeroLsn,
    InvalidQuorumProof,
}

/// Decision a follower takes after validating a [`PushBatchNotification`] against its database, segment, and position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PushVerdict {
    /// Validated notification ahead of `applied` on the followed segment: fetch `[applied+1..=lsn]` from Logkeeper now.
    TargetFetch { lsn: Lsn },
    /// Validated notification already covered by `applied`: no Logkeeper fetch needed.
    AlreadyApplied,
    /// Validated notification names another segment than the one this replica follows: probe Logkeeper immediately
    /// so fencing is observed without waiting for the poll timer.
    SegmentChanged { segment_id: SegmentId, writer_epoch: WriterEpoch },
    /// Unverified or mismatched notification: ignored completely.
    Rejected(PushRejection),
}

/// Quorum-authenticated notification emitted when a committed batch lands on Logkeeper.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PushBatchNotification {
    pub database_id: DatabaseId,
    pub lsn: Lsn,
    pub cut: Basis,
    pub proof: QuorumProofRef,
}

impl PushBatchNotification {
    /// Constructs a validated push notification bound to `database_id`, `lsn`, `cut`, and `proof`.
    pub fn new(database_id: DatabaseId, lsn: Lsn, cut: Basis, proof: QuorumProofRef) -> Result<Self> {
        match replica_step::push_batch_validation(lsn.0, cut.database_id() == database_id.0, proof.is_well_formed()) {
            replica_step::PushBuildVerdict::Valid => Ok(Self { database_id, lsn, cut, proof }),
            replica_step::PushBuildVerdict::ZeroLsn => Err(Anomaly::from_code(
                crate::errors::FOLLOWER_PROGRESS_UNAVAILABLE,
                "A committed push notification must carry a positive LSN",
            )),
            replica_step::PushBuildVerdict::ForeignCut => Err(Anomaly::from_code(
                crate::errors::FOREIGN_BASIS,
                "The push notification's cut names a different database",
            )),
            replica_step::PushBuildVerdict::InvalidProof => Err(Anomaly::from_code(
                crate::errors::FOLLOWER_PROGRESS_UNAVAILABLE,
                "The push notification carries an invalid quorum proof",
            )),
        }
    }

    /// Constructs a push notification directly from a cryptographically verified Logkeeper [`SealedFrame`].
    pub fn from_sealed_frame(
        database_id: DatabaseId,
        segment_id: SegmentId,
        writer_epoch: WriterEpoch,
        cut: Basis,
        frame: &SealedFrame,
        quorum_acks: u16,
    ) -> Result<Self> {
        if frame.witness.genesis.log_ref.log.0.to_be_bytes() != database_id.0 {
            return Err(Anomaly::from_code(
                crate::errors::FOREIGN_BASIS,
                "The sealed frame belongs to another database",
            ));
        }
        let proof = QuorumProofRef::from_sealed_frame(segment_id, writer_epoch, frame, quorum_acks)?;
        let lsn = frame.position()?;
        Self::new(database_id, lsn, cut, proof)
    }

    /// Validates this push notification for a follower reading `expected_db` on `current_segment` at `applied`.
    pub fn verify_for(
        &self,
        expected_db: DatabaseId,
        current_segment: Option<SegmentId>,
        applied: Lsn,
    ) -> PushVerdict {
        let rejection = replica_step::push_rejection_check(
            self.database_id == expected_db,
            self.cut.database_id() == expected_db.0,
            self.lsn.0,
            self.proof.is_well_formed(),
        ).map(push_rejection_from_tag);
        let same_segment = current_segment.map(|segment| segment == self.proof.segment_id());
        match notice(rejection.is_none(), same_segment, self.lsn.0, applied.0) {
            Notice::Ignored => PushVerdict::Rejected(rejection.unwrap_or(PushRejection::InvalidQuorumProof)),
            Notice::Moved => PushVerdict::SegmentChanged {
                segment_id: self.proof.segment_id(),
                writer_epoch: self.proof.writer_epoch(),
            },
            Notice::Applied => PushVerdict::AlreadyApplied,
            Notice::Fetch => PushVerdict::TargetFetch { lsn: self.lsn },
        }
    }
}

fn push_rejection_from_tag(tag: replica_step::PushRejectionTag) -> PushRejection {
    match tag {
        replica_step::PushRejectionTag::DatabaseMismatch => PushRejection::DatabaseMismatch,
        replica_step::PushRejectionTag::CutDatabaseMismatch => PushRejection::CutDatabaseMismatch,
        replica_step::PushRejectionTag::ZeroLsn => PushRejection::ZeroLsn,
        replica_step::PushRejectionTag::InvalidQuorumProof => PushRejection::InvalidQuorumProof,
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
    /// A quorum-authenticated committed batch notification arrived.
    Batch(PushBatchNotification),
    /// The bounded ring overflowed because this follower fell behind; fall back to Logkeeper catch-up.
    Lagged { skipped: u64 },
    /// Every publisher handle closed; continue normal Logkeeper polling.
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
    /// database or surfacing `Lagged` so the replica jumps straight to the latest committed head in one Logkeeper fetch.
    pub fn try_coalesce_after(&mut self, mut latest: PushBatchNotification) -> PushRecv {
        let mut total_skipped: u64 = 0;
        loop {
            match self.rx.try_recv() {
                Ok(next) => {
                    if replica_step::coalesce_replaces_latest(
                        next.database_id == latest.database_id,
                        next.proof.is_well_formed(),
                        next.proof.segment_id() == latest.proof.segment_id(),
                        next.lsn.0,
                        latest.lsn.0,
                    ) {
                        latest = next;
                    }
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
    if total_skipped > 0 {
        PushRecv::Lagged { skipped: total_skipped }
    } else {
        PushRecv::Batch(latest)
    }
}

const REPLICA_CAPACITY: usize = 32;
/// How long one wait on the log for a record past the applied position lasts before the replica waits again.
const LOG_POLL: Duration = Duration::from_secs(5);
/// How long the replica pauses after a transient catch-up failure before it reads the log again.
const RETRY_AFTER: Duration = Duration::from_millis(100);
/// A replica that could not read the end of its log for this long, or was fenced this long ago, drops what it decoded
/// and ends. It cannot learn of an erasure any more. Its holder follows the database afresh. The time that the host was
/// suspended counts.
const UNREAD_FOR: Duration = Duration::from_secs(600);
/// How long pushed positions may stand for the end of the log before the replica reads the end itself.
const HEAD_READ_EVERY: Duration = Duration::from_secs(60);
const _: () = assert!(fits(UNREAD_FOR.saturating_add(LastSeen::LOOK_EVERY), PlaintextPlace::Follower));
/// A claim a pool node keeps is asked again once this much of its lease has passed.
const CLAIM_RENEW_AFTER: Duration = Duration::from_secs(10);
// Every turn publishes, and a turn waits on the log for at most `LOG_POLL`: one more turn renews in time.
const _: () = assert!(CLAIM_RENEW_AFTER.as_secs() + 2 * LOG_POLL.as_secs() < SERVED_CLAIM_LEASE.as_secs());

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
    /// The replica follows no further: a successor writer fenced its segment, its database was parked when it opened, or
    /// its log could not be read for [`UNREAD_FOR`]. Its head stays readable while its claim stands, and no longer than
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
    /// The replica follows no further: a successor fenced its segment, or it opened on a parked database. The writer can have
    /// committed past this prefix, so it is no writer head.
    pub ended: bool,
}

enum ReplicaCommand {
    Progress(oneshot::Sender<Result<ReplicaProgress>>),
    CutEvidence { position: u64, reply: oneshot::Sender<Result<Option<rtdb_log::sealed_frame::SealedFrame>>> },
    ReadCutOpening { position: u64, reply: oneshot::Sender<Result<Option<rtdb_writer::cut_evidence::CutOpening>>> },
    Promote(oneshot::Sender<Follower>),
}

/// Active Object driving a single database's passive [`Follower`] over its log.
struct Replica {
    follower: Follower,
    /// What the follower's latest fold observed, captured before it read: the served identity of its position.
    observed: Observed,
    services: Arc<FollowedServices>,
    monotonic: Arc<dyn Monotonic>,
    applied: watch::Sender<AppliedHead>,
    commands: mpsc::Receiver<ReplicaCommand>,
    certified: watch::Receiver<u64>,
    push: Option<PushSubscription>,
    ended: bool,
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
    /// Keeps `position` under `observed`, or refuses, and then the position is not served.
    async fn keep(observed: &Observed, position: Lsn, clock: &dyn Monotonic) -> Result<Self> {
        let renew_at = clock.now().saturating_add(CLAIM_RENEW_AFTER);
        Ok(Self { position, standing: observed.serve(position).await?, renew_at })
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
            tracing::debug!(code = %error.code.name, "The replica could not read the erase ledgers; it reads them again shortly");
        }
    }

    /// Whether the folded head may not be shown yet. Asks for the missing ledger entry once its pause is over.
    async fn holds_back(&mut self) -> bool {
        if !unmasked(&self.follower, &self.services) {
            self.held_back = None;
            return false;
        }
        let due = self.held_back.is_none_or(|held| held.ask_at <= self.monotonic.now());
        // An ended replica shows nothing new, and its holder opens the database afresh.
        if !due || self.ended { return true; }
        self.refresh_missing_masks().await;
        if !unmasked(&self.follower, &self.services) {
            self.held_back = None;
            return false;
        }
        let before = self.held_back.map(|held| held.pause);
        let pause = next_pause(before, MASKS_AGAIN_FIRST, MASKS_AGAIN_MOST);
        if replica_step::mask_backoff_hit_ceiling(pause, before, MASKS_AGAIN_MOST) {
            tracing::warn!("The replica folded an erase whose ledger entry is still missing; it goes on answering at the cut before the erase");
        }
        self.held_back = Some(HeldBack { ask_at: self.monotonic.now().saturating_add(Duration::from_millis(pause)), pause });
        true
    }

    async fn publish_claimed_head(&mut self, snapshot: &mut AppliedHead) -> bool {
        let stands = self.claimed.covers(snapshot.position, self.monotonic.as_ref());
        let follows = replica_step::publish_follows_tail(self.ended, snapshot.fault.is_some());
        match publication(snapshot.position.0, self.claimed.position.0, stands, follows) {
            Publication::Folded => true,
            Publication::Claimed => match Claimed::keep(&self.observed, snapshot.position, self.monotonic.as_ref()).await {
                Ok(claimed) => {
                    self.claimed = claimed;
                    snapshot.standing = self.claimed.standing;
                    true
                }
                Err(error) => {
                    tracing::warn!(code = %error.code.name, "The replica's claim could not be kept; it publishes nothing new");
                    false
                }
            },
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

    async fn publish(&mut self) {
        if rtdb_buggify::buggify!("database::stall_read_progress") {
            rtdb_effects::yield_now().await;
        }
        // A head that is held back leaves the one before it published. Its claim is renewed as for any other head, so readers
        // keep it, but it gets no younger: `shown` stays.
        let held_back = self.holds_back().await;
        let mut snapshot = if held_back {
            let shown = self.applied.borrow().clone();
            AppliedHead { ended: self.ended, fault: self.follower.regressed().cloned(), ..shown }
        } else {
            AppliedHead::of(&self.follower, &self.services, self.ended, self.claimed.standing)
        };
        // Once ended the replica serves nothing new and asks for no claim: its holder reopens the database, and the claim
        // it has runs out. The turn that met the fence may have folded further first, or a turn before it folded a
        // position whose claim was refused, so the end alone is published over the head the claim covers. Before that, the
        // claim on the unended tail is in a served log before any reader can see the position; a claim that cannot be kept
        // leaves the published head where it was, until its own claim lapses, and the next turn publishes again.
        if snapshot.head.is_some() && !self.publish_claimed_head(&mut snapshot).await {
            return;
        }
        if !held_back { self.shown = self.last_seen; }
        let _ = self.applied.send_replace(snapshot);
    }

    /// Follows the log until every handle is gone or the replica is promoted: each turn waits for a record past the
    /// applied position (or a command), folds the log to its head and publishes the result. A transient failure keeps
    /// the safe prefix and pauses before the next read; a regression latches and stops the following, never the
    /// commands.
    async fn run(mut self) {
        let mut retry_at: Option<Tick> = None;
        let clock = Arc::clone(&self.monotonic);
        loop {
            let shown = self.shown;
            // Before the turn, so neither a queue of commands nor a read that hangs keeps the rows past their time.
            let turn = tokio::select! {
                biased;
                () = shown.over(clock.as_ref()) => Turn::Unread,
                turn = self.turn(&mut retry_at) => turn,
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

    async fn turn(&mut self, retry_at: &mut Option<Tick>) -> Turn {
        let monotonic = Arc::clone(&self.monotonic);
        let following = replica_step::replica_following(self.follower.regressed().is_some(), self.ended);
        let log = self.follower.db_log().clone();
        let applied = self.follower.position();
        let paused = *retry_at;
        let next_record = async move {
            if let Some(at) = paused {
                monotonic.sleep_until(at).await;
            }
            let until = monotonic.now().saturating_add(LOG_POLL);
            log.wait_after(applied, until).await
        };
        let (clock, ask_at) = (Arc::clone(&self.monotonic), self.held_back.map(|held| held.ask_at));
        let masks_due = async move {
            match ask_at {
                Some(at) => clock.sleep_until(at).await,
                None => std::future::pending().await,
            }
        };
        // Only a verified push can request a specific LSN. Other wakeups ask for the log head.
        let request = tokio::select! {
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
                    let result = self.services.archive.follower_cut_evidence(&self.follower, position, false).await;
                    let _ = reply.send(result);
                    return Turn::Again;
                }
                Some(ReplicaCommand::ReadCutOpening { position, reply }) => {
                    let result = self.services.archive.follower_read_cut_opening(&self.follower, position).await;
                    let _ = reply.send(result);
                    return Turn::Again;
                }
            },
            changed = self.certified.changed(), if following && retry_at.is_none() => {
                if changed.is_err() { return Turn::Closed; }
                let position = *self.certified.borrow_and_update();
                // A read index is a basis, not a segment LSN.
                if self.applied.borrow().admits(position) { return Turn::Again; }
                Ok(None)
            }
            push_event = recv_push(&mut self.push), if following && self.push.is_some() => {
                *retry_at = None;
                match push_event {
                    PushRecv::Batch(batch) => {
                        let log = self.follower.db_log();
                        let segment = log.seat().map(|seat| seat.segment().id);
                        match batch.verify_for(DatabaseId::from(log.database), segment, applied) {
                            PushVerdict::TargetFetch { lsn } => Ok(Some(lsn)),
                            PushVerdict::SegmentChanged { .. } => Ok(None),
                            PushVerdict::AlreadyApplied => return Turn::Again,
                            PushVerdict::Rejected(reason) => {
                                tracing::debug!(?reason, "Ignored unverified or mismatched replica push notification");
                                return Turn::Again;
                            }
                        }
                    }
                    PushRecv::Lagged { skipped } => {
                        tracing::debug!(skipped, "Replica push stream lagged; falling back to Logkeeper catch-up");
                        Ok(None)
                    }
                    PushRecv::Closed => {
                        self.push = None;
                        return Turn::Again;
                    }
                }
            }
            () = masks_due, if following && ask_at.is_some() => {
                self.publish().await;
                return Turn::Again;
            }
            waited = next_record, if following => waited.map(|()| None),
        };
        let result = match request {
            Ok(target) => self.catch_up(target).await,
            Err(error) => Err(error),
        };
        // Only a following turn reaches here, so a fence ends this segment exactly once.
        *retry_at = None;
        let failed = result.as_ref().err().map(|error| {
            if error.is(&Kind::Conflict(ConflictKind::Fenced)) { ReadFailure::Fenced } else { ReadFailure::Other }
        });
        match turn_end(failed, self.follower.regressed().is_some()) {
            TurnEnd::Follows | TurnEnd::Faulted => {}
            TurnEnd::Ends => {
                self.ended = true;
                self.settle_served().await;
            }
            TurnEnd::ReadsAgain => {
                if let Err(error) = &result {
                    tracing::debug!(code = %error.code.name, "The replica could not read its log; it reads again shortly");
                }
                *retry_at = Some(self.monotonic.now().saturating_add(RETRY_AFTER));
            }
        }
        self.publish().await;
        Turn::Again
    }

    /// The followed segment was fenced: reads the head once, so that an end it records settles what this replica served
    /// ([`rtdb_log::checked_head`]). A head that still names the segment, or a failed read, leaves the claims to the
    /// database's next checked head read.
    async fn settle_served(&self) {
        let Some(seat) = self.follower.db_log().seat() else { return };
        let settled = match seat.log.head().await {
            Ok(head) => rtdb_log::checked_head(&seat.log, &head.value),
            Err(error) => Err(rtdb_log::log_error(error)),
        };
        if let Err(error) = settled {
            tracing::debug!(code = %error.code.name, "The fenced replica could not read its head; the next checked head read settles what it served");
        }
    }

    async fn catch_up(&mut self, target: Option<Lsn>) -> Result<()> {
        self.observed = self.follower.db_log().observe();
        let started = HeldSince::now(self.monotonic.as_ref());
        // A fetch up to a pushed position says nothing of what the log holds past it, such as a later erase.
        if let Some(lsn) = target.filter(|_| self.last_seen.within(HEAD_READ_EVERY, self.monotonic.as_ref())) {
            if rtdb_buggify::buggify!("database::delay_target_fetch") {
                rtdb_effects::yield_now().await;
            }
            let targeted = self.follower.catch_up_to(lsn).await.map(drop);
            let Err(error) = targeted else { return Ok(()) };
            if replica_step::target_catch_up_aborts(
                error.is(&Kind::Conflict(ConflictKind::Fenced)),
                self.follower.regressed().is_some(),
            ) {
                return Err(error);
            }
        }
        self.follower.catch_up_head().await.map(drop)?;
        self.last_seen.saw(started);
        Ok(())
    }

    /// Catches up to the log head now and answers the prefix the follower holds then, which is the writer's head unless the
    /// replica ended. A fenced log still answers: a successor's records are not this follower's to wait for.
    async fn progress(&mut self) -> Result<ReplicaProgress> {
        self.observed = self.follower.db_log().observe();
        let started = HeldSince::now(self.monotonic.as_ref());
        let mut ended = self.ended;
        match self.follower.catch_up_head().await.map(drop) {
            Ok(()) => self.last_seen.saw(started),
            // A successor's erases are not in this segment, so its prefix keeps the age it had.
            Err(error) if replica_step::progress_fenced_ends(
                error.is(&Kind::Conflict(ConflictKind::Fenced)),
                self.follower.committed().is_some(),
            ) => ended = true,
            Err(error) => return Err(error),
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
    db_log: SegmentLog,
    services: Arc<FollowedServices>,
    monotonic: Arc<dyn Monotonic>,
    _task: Arc<AbortOnDropHandle<()>>,
}

impl ReplicaHandle {
    /// Spawns a replica Active Object owning the seed's follower, masking every head it publishes with the
    /// database's erase ledgers, and starts it following the log. Refuses when the seed's position cannot be claimed.
    pub async fn spawn(seed: FollowerSeed, monotonic: Arc<dyn Monotonic>) -> Result<Self> {
        Self::spawn_inner(seed, monotonic, None).await
    }

    /// Spawns a push-tailing replica Active Object that wakes immediately on quorum-authenticated committed batch
    /// notifications from `push` and fetches `[applied+1..=lsn]` directly from Logkeeper without waiting for the
    /// log poll timer, falling back seamlessly to Logkeeper catch-up on `Lagged` or channel close.
    pub async fn spawn_with_push(seed: FollowerSeed, monotonic: Arc<dyn Monotonic>, push: PushSubscription) -> Result<Self> {
        Self::spawn_inner(seed, monotonic, Some(push)).await
    }

    async fn spawn_inner(seed: FollowerSeed, monotonic: Arc<dyn Monotonic>, push: Option<PushSubscription>) -> Result<Self> {
        let FollowerSeed { follower, observed, services } = seed;
        let ended = follower.db_log().seat().is_none();
        let last_seen = LastSeen::new(HeldSince::now(monotonic.as_ref()), UNREAD_FOR, PlaintextPlace::Follower);
        let claimed = Claimed::keep(&observed, follower.position(), monotonic.as_ref()).await?;
        let held_back = unmasked(&follower, &services).then(|| HeldBack { ask_at: monotonic.now(), pause: MASKS_AGAIN_FIRST });
        let initial = if held_back.is_some() {
            AppliedHead::none(follower.epoch(), ended, claimed.standing)
        } else {
            AppliedHead::of(&follower, &services, ended, claimed.standing)
        };
        let db_log = follower.db_log().clone();
        let (applied_tx, applied_rx) = watch::channel(initial);
        let (commands_tx, commands_rx) = mpsc::channel(REPLICA_CAPACITY);
        let (certified, hints) = watch::channel(0);
        let replica = Replica {
            follower,
            observed,
            services: Arc::clone(&services),
            monotonic: Arc::clone(&monotonic),
            applied: applied_tx,
            commands: commands_rx,
            certified: hints,
            push,
            ended,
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
            db_log,
            services,
            monotonic,
            _task: Arc::new(AbortOnDropHandle::new(task)),
        })
    }

    /// Coalesce writer pushes on this handle only. A replacement after a fence
    /// starts with an empty high-water mark. Polling still repairs missed hints.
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

    /// Conservative X-7 keeper clock uncertainty bounds (`policy_floor ∪ observed_clock_bounds`)
    /// governing this followed replica's log handle, when seated.
    pub fn fleet_clock_bounds(&self) -> Option<rtdb_domain::lapse::ClockBounds> {
        self.db_log.seat().map(|seat| seat.log.fleet_clock_bounds())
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
        match state.answer_at(min_cut, self.monotonic.as_ref()) {
            Answer::Head => state.head.ok_or_else(replica_unloaded),
            Answer::Faulted => Err(state.fault.unwrap_or_else(replica_unloaded)),
            Answer::Unclaimed => Err(claim_lapsed()),
            Answer::Behind => Err(behind(min_cut, state.cut_position())),
        }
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

    /// Reads the original Home frame for a cut already applied by this follower replica.
    pub async fn cut_evidence(&self, position: u64) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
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
    async fn a_closed_replica_wins_over_a_simultaneously_elapsed_cut_deadline() {
        let clock = rtdb_effects::system::monotonic();
        let (head, watch) = watch::channel(applied(0, false));
        let until = clock.now() + READ_CUT_WAIT;
        let mut waiting = Box::pin(wait_for_cut(&watch, 1, clock.as_ref(), until));
        assert!(futures::poll!(&mut waiting).is_pending());
        tokio::time::advance(READ_CUT_WAIT).await;
        drop(head);
        let error = waiting.await.err().expect("a closed watch must refuse the read");
        assert_eq!(error.code, replica_closed().code);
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
        let started = tokio::time::Instant::now();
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
        assert!(started.elapsed() < READ_CUT_WAIT + last_second);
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
            progress.changed(tokio::time::Instant::from_std(deadline.into_std())).await.unwrap();
            assert!(clock.now() >= deadline);
        });
    }

    #[tokio::test(start_paused = true)]
    async fn a_feed_waits_for_what_the_replica_publishes_and_not_for_what_the_log_holds() {
        let (head, watch) = watch::channel(applied(1, false));
        let mut progress = AppliedProgress::follow(rtdb_effects::system::monotonic(), watch);
        progress.mark_seen();
        let until = tokio::time::Instant::now() + READ_CUT_WAIT;
        let mut waiting = Box::pin(progress.changed(until));
        assert!(futures::poll!(&mut waiting).is_pending());
        head.send_replace(applied(1, false));
        assert!(futures::poll!(&mut waiting).is_pending(), "a turn that published the same position is no progress");
        head.send_replace(applied(2, false));
        waiting.await.unwrap();
        progress.mark_seen();
        head.send_replace(applied(2, true));
        progress.changed(until).now_or_never().expect("the end of the replica wakes the feed").unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_change_page_rechecks_coalesced_progress_during_a_read_and_stops_on_cancellation() {
        use rtdb_adapter_feeds::feeds::{ChangeImages, ChangeOrder, ChangePage, Changes};
        use rtdb_query::changes::Interval;
        use tokio::time::Instant;
        use tokio_util::sync::CancellationToken;

        let (head, watch) = watch::channel(applied(1, false));
        let progress = AppliedProgress::follow(rtdb_effects::system::monotonic(), watch);
        let after = Basis::new([1; 16], 1);
        let request = Changes {
            tables: Default::default(), after: Some(after), until: None,
            order: ChangeOrder::Ascending, images: ChangeImages::Both, limit: 1, wait: READ_CUT_WAIT,
        };
        let cancel = CancellationToken::new();
        let reads = Cell::new(0_usize);
        let mut waiting = Box::pin(request.poll_attachment(ready(progress), Instant::now, &cancel, crate::serving::interrupted, || {
            let position = head.borrow().position.0;
            assert_eq!([1, 3].get(reads.get()), Some(&position));
            reads.set(reads.get() + 1);
            if position == 1 {
                head.send_replace(applied(2, false));
                head.send_replace(applied(3, false));
            }
            ready(Ok(ChangePage {
                restored: None, groups: Vec::new(), through: Basis::new([1; 16], position),
                coverage: Interval::new(1, None, position, position, false).unwrap().page(None),
            }))
        }));
        assert!(futures::poll!(&mut waiting).is_pending());
        assert_eq!(reads.get(), 2);
        assert!(!head.is_closed());

        cancel.cancel();
        let error = waiting.as_mut().now_or_never().expect("cancellation must end the wait immediately")
            .err().expect("the page was cancelled");
        assert_eq!(error.code, crate::errors::REQUEST_CANCELLED);
        assert_eq!(reads.get(), 2);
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

    fn push_notification(db: DatabaseId, segment: u128, epoch: u64, lsn: u64) -> PushBatchNotification {
        let proof = QuorumProofRef::verified(SegmentId(segment), WriterEpoch(epoch), [lsn as u8 | 1; 32], 3).unwrap();
        PushBatchNotification::new(db, Lsn(lsn), Basis::new(db.0, lsn), proof).unwrap()
    }

    #[test]
    fn quorum_proof_rejects_zero_epoch_digest_or_quorum_acks() {
        assert!(QuorumProofRef::verified(SegmentId(1), WriterEpoch(0), [1; 32], 3).is_err());
        assert!(QuorumProofRef::verified(SegmentId(1), WriterEpoch(1), [0; 32], 3).is_err());
        assert!(QuorumProofRef::verified(SegmentId(1), WriterEpoch(1), [1; 32], 0).is_err());
        assert!(QuorumProofRef::verified(SegmentId(1), WriterEpoch(1), [1; 32], 2).is_ok());
    }

    #[test]
    fn verify_for_rejects_mismatched_or_unverified_and_accepts_valid_ahead_pushes() {
        let db = DatabaseId::from_log_number(7);
        let other = DatabaseId::from_log_number(8);
        let valid = push_notification(db, 11, 2, 10);

        assert_eq!(valid.verify_for(db, Some(SegmentId(11)), Lsn(5)), PushVerdict::TargetFetch { lsn: Lsn(10) });
        assert_eq!(valid.verify_for(db, Some(SegmentId(11)), Lsn(10)), PushVerdict::AlreadyApplied);
        assert_eq!(
            valid.verify_for(db, Some(SegmentId(9)), Lsn(5)),
            PushVerdict::SegmentChanged { segment_id: SegmentId(11), writer_epoch: WriterEpoch(2) }
        );
        assert_eq!(
            valid.verify_for(other, Some(SegmentId(11)), Lsn(5)),
            PushVerdict::Rejected(PushRejection::DatabaseMismatch)
        );

        let unverified = PushBatchNotification {
            database_id: db,
            lsn: Lsn(12),
            cut: Basis::new(db.0, 12),
            proof: QuorumProofRef {
                segment_id: SegmentId(11),
                writer_epoch: WriterEpoch(2),
                frame_digest: [0; 32],
                quorum_acks: 3,
            },
        };
        assert_eq!(
            unverified.verify_for(db, Some(SegmentId(11)), Lsn(5)),
            PushVerdict::Rejected(PushRejection::InvalidQuorumProof)
        );
    }

    #[tokio::test]
    async fn slow_subscriber_never_blocks_publisher_and_surfaces_lagged_fallback() {
        let db = DatabaseId::from_log_number(42);
        let feed = ReplicaPushFeed::new(4);
        let mut fast = feed.subscribe();
        let mut stalled = feed.subscribe();

        for lsn in 1..=20 {
            assert_eq!(feed.publish(push_notification(db, 1, 1, lsn)), PublishOutcome::Delivered(2));
            if lsn <= 4 {
                assert_eq!(fast.recv().await, PushRecv::Batch(push_notification(db, 1, 1, lsn)));
            }
        }
        assert_eq!(feed.published_count(), 20);

        match stalled.recv().await {
            PushRecv::Lagged { skipped } => assert!(skipped >= 16, "expected >=16 skipped, got {skipped}"),
            other => panic!("expected Lagged, got {other:?}"),
        }
        assert_eq!(stalled.recv().await, PushRecv::Batch(push_notification(db, 1, 1, 17)));
    }

    #[tokio::test]
    async fn burst_notifications_coalesce_to_highest_lsn() {
        let db = DatabaseId::from_log_number(99);
        let feed = ReplicaPushFeed::new(16);
        let mut sub = feed.subscribe();

        for lsn in 1..=6 {
            feed.publish(push_notification(db, 3, 2, lsn));
        }
        let PushRecv::Batch(first) = sub.recv().await else { panic!("expected first batch") };
        assert_eq!(first.lsn, Lsn(1));
        assert_eq!(sub.try_coalesce_after(first), PushRecv::Batch(push_notification(db, 3, 2, 6)));
    }

    #[tokio::test]
    async fn a_lag_wakes_replay_before_the_retained_burst_and_close() {
        let db = DatabaseId::from_log_number(42);
        let feed = ReplicaPushFeed::new(2);
        let mut push = Some(feed.subscribe());
        for lsn in [1, 4, 3] {
            feed.publish(push_notification(db, 1, 1, lsn));
        }
        drop(feed);

        assert_eq!(recv_push(&mut push).await, PushRecv::Lagged { skipped: 1 });
        assert_eq!(recv_push(&mut push).await, PushRecv::Batch(push_notification(db, 1, 1, 4)));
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
impl FloorFrameRead for FollowedRead {
    async fn floor_frame(
        &self, log: &rtdb_log::DatabaseLog, head: &rtdb_log::scoped_head::HeadObservation,
        archive: Option<&rtdb_reclaim_ledger::seal_archive::Archive<'_>>, version: rtdb_storage_encoding::coord::Version,
    ) -> Result<Option<rtdb_log::sealed_frame::SignedHomeBoundary>> {
        self.head()?;
        let frame = VerifiedFloorFrames.floor_frame(log, head, archive, version).await?;
        self.head()?;
        Ok(frame)
    }
}

#[async_trait::async_trait]
impl ReadPipeline for FollowedRead {
    async fn applied_frontier(&self) -> Result<rtdb_fold_persisted::AppliedFrontier> { Ok(self.head()?.frontier()) }
}
