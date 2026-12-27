//! The pool feed: which databases of a pool changed, and to what.
//!
//! [`PoolFeed`] pulls commits from each keeper and reads the heads they name ([`commits`]). [`FeedSubscription`] follows it
//! for one subscriber, and [`PoolFeedVerifier`] judges what it tells.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![recursion_limit = "256"]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use following::{Cancellation, End, FeedAct, FeedNews, Following};
use futures::{FutureExt, future::BoxFuture};
use rtdb_log::physical::{
    AcceptedPage, BatchSeal, DurablePoint, EndCause, Head, Lsn, Predecessor, ReadResult, Cause, SealedCut, SegmentGenesis,
    SegmentRef, chain_base,
};
use rtdb_domain::placement::{DbRef, Scope};
use rtdb_effects::actor::{Desk, Sources, drive_exclusive};
use rtdb_log::{ended::HeadEnd, head_annex::HeadAnnex, log_address};
use rtdb_log::scoped_head::{HeadObservation, HeadProjection};
use rtdb_log::segment_continuity::{ContinuityRefusal, SegmentContinuation};
use rtdb_frame_evidence::writer_evidence::{BatchEnd, VerifiedSeal};
use rtdb_value::error::{Anomaly, Result, Retry};
use tokio_util::sync::CancellationToken;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod advance;
pub use advance::{IncompleteHistory, SealStep};
pub mod commits;
pub use commits::{
    COMMIT_POLL_PERIOD, CommitSource, CommitWait, DatabasePage, FeedSelection, KeeperRoster, PoolFeed,
};
pub mod position;
pub use position::{FeedPosition, KeeperCursor, KeeperPoint};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod feed_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_feed_w43_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cursor_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod following;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod head_read;
pub use head_read::{Claim, FeedPoint, HeadReads, HeadSweeps};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod position_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ring_step;
pub mod errors;

/// The longest that a subscription waits for a commit before it reads again. It then tells its subscriber where the feed
/// stands, so a subscriber that resumes finds its position while the keepers still hold the commits after it.
pub const COMMIT_WAIT: Duration = Duration::from_secs(30);

/// How often a follower reads each followed database's head from its register and its segment's keepers, whatever the
/// keepers name. While those reads succeed, an advance that the feed does not tell is delivered by the first read after it
/// commits, or the follower is told by the second that its history is incomplete. A subscription to one database ends when
/// two of them in a row give no head.
pub const HEAD_READ_PERIOD: Duration = Duration::from_secs(30);

/// Pure classification of a committed head transition (Pass C §3.3, T28, T31, T32, Amendment 7).
///
/// Carries no cause field, no database-deadline `Due` kind, and no `RootsRotated` event
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedChangeKind {
    Hot { writer_epoch: u64 },
    Cold { through: u64 },
    Suspended,
    Resuming,
    Quarantined,
    /// How the database ended. Only a drop says that the data goes. A split and a loss name the databases that carry it on.
    Ended(HeadEnd),
}

/// The lifecycle state the control plane projects from the head's standing record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedStanding {
    Serving,
    Suspended,
    Resuming,
    Quarantined,
    /// How the End of the head says that the database ended ([`rtdb_log::ended::head_end`]). Every ended head comes with it.
    Ended(HeadEnd),
}

fn head_shape(head: &Head) -> feed_step::HeadShape {
    match head {
        Head::Open { .. } => feed_step::HeadShape::Hot,
        Head::Sealed { .. } => feed_step::HeadShape::Cold,
        Head::Ended { .. } => feed_step::HeadShape::End,
    }
}

fn standing_tag(standing: &FeedStanding) -> feed_step::StandingTag {
    match standing {
        FeedStanding::Serving => feed_step::StandingTag::Serving,
        FeedStanding::Suspended => feed_step::StandingTag::Suspended,
        FeedStanding::Resuming => feed_step::StandingTag::Resuming,
        FeedStanding::Quarantined => feed_step::StandingTag::Quarantined,
        FeedStanding::Ended(_) => feed_step::StandingTag::Ended,
    }
}

fn classify_head_error(head: &Head) -> Anomaly {
    let detail = match head {
        Head::Ended { .. } => "An ended head came without how it ended",
        Head::Open { .. } | Head::Sealed { .. } => "A head without an End came as ended",
    };
    Anomaly::from_code(errors::POOL_FEED_CODEC, detail)
}

fn materialize_change(change: feed_step::ClassifiedChange, head: &Head, standing: &FeedStanding) -> Result<FeedChangeKind> {
    Ok(match change {
        feed_step::ClassifiedChange::Ended => match standing {
            FeedStanding::Ended(end) => FeedChangeKind::Ended(end.clone()),
            _ => return Err(classify_head_error(head)),
        },
        feed_step::ClassifiedChange::Quarantined => FeedChangeKind::Quarantined,
        feed_step::ClassifiedChange::Suspended => FeedChangeKind::Suspended,
        feed_step::ClassifiedChange::Resuming => FeedChangeKind::Resuming,
        feed_step::ClassifiedChange::Hot => FeedChangeKind::Hot { writer_epoch: head.recorded().0 },
        feed_step::ClassifiedChange::Cold => {
            FeedChangeKind::Cold { through: head.recorded().0 }
        }
    })
}

/// Pure head classifier (T28): inspects the committed `Head`, `HeadAnnex`, and projected standing. A head and a standing
/// of which only one says that the database ended are refused, because a subscriber takes a drop for the proof that the data goes.
pub fn classify_head(
    head: &Head,
    annex: &HeadAnnex,
    standing: &FeedStanding,
) -> Result<FeedChangeKind> {
    let change = feed_step::classify_head_step(head_shape(head), standing_tag(standing))
        .ok_or_else(|| classify_head_error(head))?;
    materialize_change(change, head, standing)
}

/// One classified head change delivered in a [`FeedPage`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedChange {
    pub db: DbRef,
    pub feed_key: Bytes,
    pub head_version: u64,
    pub head: Head,
    /// The low half of the id of the keeper that named the commit, and 0 for a head that was read without one.
    pub source_id: u64,
    /// Where the page of that keeper ended in its write-ahead log. Both only help to trace a change.
    pub source_seq: u64,
    pub kind: FeedChangeKind,
    pub seal: Option<(Arc<SegmentGenesis>, BatchSeal)>,
    pub birth: Option<Bytes>,
}

/// Whether a [`FeedPage`] left anything to read at once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FeedPageEnd {
    /// Every keeper that answered had nothing more, and no head is left to read after a gap. It is no proof that every
    /// commit was told ([`HeadSweeps`]).
    CaughtUp,
    /// The reader must read again from the page's position.
    More,
}

/// One page of the feed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedPage {
    pub changes: Vec<FeedChange>,
    pub position: FeedPosition,
    pub end: FeedPageEnd,
}

/// Error from a single [`PoolFeed::read_page`] attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedPollError {
    /// No keeper answered.
    KeeperRefused(Cause),
    /// RTDB's own records or a database's head could not be read.
    Unread(Anomaly),
}

/// Typed terminal end of a [`FeedSubscription`] (Pass C §2, §3.3, I05-16, I05-18, I09-51).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedEnd {
    /// The keeper denied the feed scope.
    NotInScope,
    /// The owner rejected the request as malformed.
    MalformedRequest,
    /// Storage denied the request definitively.
    StorageDenied { access: rtdb_log::physical::StorageAccess, object: String },
    /// The keeper's reply failed integrity checks.
    Corrupted,
    /// Bounded backoff exhausted; carries the resumable [`FeedPosition`].
    Unavailable { position: Option<FeedPosition> },
    /// A record or a head cannot be read, and no second attempt changes that.
    Unread(Anomaly),
    /// Cancelled cleanly by subscriber or shutdown.
    Cancelled,
}

impl FeedEnd {
    pub fn into_anomaly(self) -> Anomaly {
        match self {
            Self::NotInScope => rtdb_log::log_error(Cause::NotInScope),
            Self::StorageDenied { access, object } => rtdb_log::log_error(Cause::StorageDenied { access, object }),
            Self::MalformedRequest => rtdb_log::log_error(Cause::Malformed),
            Self::Corrupted => rtdb_log::log_error(Cause::Corrupted),
            Self::Unavailable { .. } => Anomaly::from_code(errors::UNAVAILABLE, "Pool feed subscription ended after bounded backoff"),
            Self::Unread(error) => error,
            Self::Cancelled => Anomaly::from_code(errors::CANCELLED, "Pool feed subscription cancelled"),
        }
    }
}

/// Bounded backoff configuration for [`FeedSubscription`] (no 250 ms forever loop, I05-16, I09-51).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SubscriptionConfig {
    pub max_consecutive_failures: u32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub page_limit: usize,
    /// Bound of each [`PoolFeed::await_commit`].
    pub commit_wait: Duration,
}

impl Default for SubscriptionConfig {
    fn default() -> Self {
        Self {
            max_consecutive_failures: 5,
            initial_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_secs(5),
            page_limit: 256,
            commit_wait: COMMIT_WAIT,
        }
    }
}

/// Follows the feed for one subscriber: it reads pages, delivers them, waits for commits and pauses after refusals.
/// [`Following`] decides, and [`drive_exclusive`] is its loop.
pub struct FeedSubscription {
    feed: Arc<PoolFeed>,
    selection: FeedSelection,
    position: Option<FeedPosition>,
    config: SubscriptionConfig,
}

impl FeedSubscription {
    pub fn new(
        feed: Arc<PoolFeed>,
        selection: FeedSelection,
        initial_position: Option<FeedPosition>,
        config: SubscriptionConfig,
    ) -> Self {
        Self { feed, selection, position: initial_position, config }
    }

    pub fn position(&self) -> Option<&FeedPosition> { self.position.as_ref() }

    /// Runs the subscription until its subscriber wants no more, or until a refusal that no second attempt changes or too many
    /// others in a row. It delivers the first page, each page with changes, and the position it reached in
    /// [`SubscriptionConfig::commit_wait`] without any.
    pub async fn run<F, Fut>(
        self,
        cancellation: CancellationToken,
        deliver: F,
    ) -> FeedEnd
    where
        F: FnMut(FeedPage) -> Fut + Send,
        Fut: std::future::Future<Output = bool> + Send,
    {
        let most = self.config.max_consecutive_failures;
        let mut desk = FeedDesk { subscription: self, deliver, delivered: None, elapsed: false, page: None, broken: None };
        let followed = drive_exclusive(Following::new(most), &mut desk, &mut Cancel(cancellation)).await;
        #[allow(clippy::expect_used, reason = "`drive_exclusive` answers only an ended core, and it is broken only by a refusal that the desk filed. A made-up end would tell the subscriber a wrong position.")]
        match followed.end().expect("the subscription has ended") {
            End::Cancelled => FeedEnd::Cancelled,
            End::Unavailable => FeedEnd::Unavailable { position: desk.subscription.position },
            End::Broken => desk.broken.expect("a broken subscription has its answer"),
        }
    }
}

/// The owner's cancellation of a subscription.
struct Cancel(CancellationToken);

impl Sources<Following, FeedNews> for Cancel {
    fn sources(&mut self, _: &Following) -> Vec<(Cancellation, BoxFuture<'_, FeedNews>)> {
        vec![(Cancellation, self.0.cancelled().map(|()| FeedNews::Cancelled).boxed())]
    }
}

/// Reads, delivers and waits for one subscription, as its [`Following`] decides.
struct FeedDesk<F> {
    subscription: FeedSubscription,
    deliver: F,
    /// The position of the last page that was delivered.
    delivered: Option<FeedPosition>,
    /// A wait reached its bound since then.
    elapsed: bool,
    /// The page to deliver.
    page: Option<FeedPage>,
    broken: Option<FeedEnd>,
}

impl<F> Sources<Following, FeedNews> for FeedDesk<F> {
    fn sources(&mut self, _: &Following) -> Vec<(Cancellation, BoxFuture<'_, FeedNews>)> {
        Vec::new()
    }
}

impl<F, Fut> Desk<Following, FeedNews> for FeedDesk<F>
where
    F: FnMut(FeedPage) -> Fut + Send,
    Fut: std::future::Future<Output = bool> + Send,
{
    fn hear(&mut self, news: FeedNews) -> FeedNews {
        news
    }

    async fn carry_out(&mut self, act: FeedAct) -> FeedNews {
        let FeedSubscription { feed, selection, position, config } = &mut self.subscription;
        match act {
            FeedAct::Read => match feed.read_page(selection, position.as_ref(), config.page_limit).await {
                Ok(page) => self.take_in(page),
                Err(error) => self.refused(error),
            },
            FeedAct::Deliver => {
                #[allow(clippy::expect_used, reason = "Only a page that tells something is delivered, and the desk filed it. The position is past it already, so a lost page would be a silent gap.")]
                let page = self.page.take().expect("a page to deliver");
                FeedNews::Delivered { more: (self.deliver)(page).await }
            }
            FeedAct::Wait => {
                #[allow(clippy::expect_used, reason = "A wait follows only a page, and each page sets the position.")]
                let position = position.as_mut().expect("a page was read");
                match feed.await_commit(selection, position, config.commit_wait).await {
                    Ok(waited) => {
                        self.elapsed |= waited == CommitWait::Elapsed;
                        FeedNews::Waited
                    }
                    Err(error) => self.refused(error),
                }
            }
            FeedAct::Pause { refusals } => {
                sleep_pause(feed.clock.as_ref(), *config, refusals).await;
                FeedNews::Paused
            }
        }
    }
}

async fn sleep_pause(clock: &dyn bijection_effects::Monotonic, config: SubscriptionConfig, refusals: u32) {
    let factor = page_step::pause_factor(feed_step::backoff_shift(refusals));
    let pause = config.initial_backoff.saturating_mul(factor).min(config.max_backoff);
    clock.sleep(pause).await;
}

impl<F> FeedDesk<F> {
    fn take_in(&mut self, page: FeedPage) -> FeedNews {
        let moved = self.delivered.as_ref() != Some(&page.position);
        let feed_step::PageDisposition { tells, caught_up } = feed_step::page_disposition(
            page.changes.is_empty(),
            page.end == FeedPageEnd::CaughtUp,
            self.delivered.is_none() || (self.elapsed && moved),
        );
        self.subscription.position = Some(page.position.clone());
        if tells {
            self.delivered = Some(page.position.clone());
            self.elapsed = false;
            self.page = Some(page);
        }
        FeedNews::Page { tells, caught_up }
    }

    fn refused(&mut self, error: FeedPollError) -> FeedNews {
        let end = match error {
            FeedPollError::Unread(error) if error.retry() == Retry::Never => FeedEnd::Unread(error),
            FeedPollError::Unread(_) => return FeedNews::Refused,
            FeedPollError::KeeperRefused(Cause::Malformed) => FeedEnd::MalformedRequest,
            FeedPollError::KeeperRefused(Cause::NotInScope) => FeedEnd::NotInScope,
            FeedPollError::KeeperRefused(Cause::Corrupted) => FeedEnd::Corrupted,
            FeedPollError::KeeperRefused(Cause::StorageDenied { access, object }) => {
                FeedEnd::StorageDenied { access, object }
            }
            FeedPollError::KeeperRefused(_) => return FeedNews::Refused,
        };
        self.broken = Some(end);
        FeedNews::Broken
    }
}

/// Head, genesis, and batch-seal continuity verification over a pool's log, runnable with every
/// database detached.
pub struct PoolFeedVerifier {
    log: rtdb_log::PoolLog,
}

impl PoolFeedVerifier {
    pub fn new(log: rtdb_log::PoolLog) -> Self {
        Self { log }
    }

    pub fn scope(&self) -> &Scope { &self.log.scope }

    /// Refuses a head that does not verify as `Corrupted`, and one of another replication policy as [`Cause::OtherReplication`].
    pub fn verify_head(&self, address: &DbRef, observed: &HeadProjection) -> ReadResult<()> {
        let log = self.log.database(address.db);
        if !feed_step::head_binding_matches(&log.db == address, observed.head.owner == log_address::group_id(&address.pool)) {
            return Err(Cause::Corrupted);
        }
        match &observed.head.value {
            Head::Open { segment, writer, genesis } => {
                if !feed_step::hot_genesis_matches(genesis.log_ref == log_address::log_ref(address), genesis.id() == *segment, genesis.writer == *writer) {
                    return Err(Cause::Corrupted);
                }
                return self.verify_genesis(genesis);
            }
            Head::Ended { cause: EndCause::Closed { last: Some(last), .. }, .. } =>
                rtdb_log::physical::Cause::refuse_other(self.log.verifier.now().replication(), &last.members)?,
            _ => {}
        }
        log.check_head(&observed.head.value).map_err(|refusal| match refusal {
            Cause::OtherReplication { .. } => refusal,
            _ => Cause::Corrupted,
        })
    }

    /// Refuses a segment that does not verify as `Corrupted`, and one of another replication policy as
    /// [`Cause::OtherReplication`].
    pub fn verify_genesis(&self, genesis: &SegmentGenesis) -> ReadResult<()> {
        rtdb_log::physical::Cause::refuse_other(self.log.verifier.now().replication(), &genesis.members)?;
        if !feed_step::genesis_scope_valid(
            genesis.verify_kept(self.log.verifier.as_ref()).is_ok(),
            genesis.log_ref.cluster == log_address::cluster(&self.log.scope.cell),
            genesis.log_ref.owner == log_address::group_id(&self.log.scope.pool),
        ) {
            return Err(Cause::Corrupted);
        }
        Ok(())
    }

    /// A closing seal over a sealed head keeps the cut and the proof of that head.
    fn links_sealed_to_closed(cut: &SealedCut, proof: &DurablePoint, next: &Head) -> std::result::Result<(), IncompleteHistory> {
        if let Head::Ended { cut: ended, cause: EndCause::Closed { proof: ended_proof, last: None, .. } } = next
            && !feed_step::sealed_end_matches(ended == cut, ended_proof == proof)
        {
            return Err(IncompleteHistory);
        }
        Ok(())
    }

    fn links_sealed_to_open(cut: &SealedCut, proof: &DurablePoint, next: &Head) -> std::result::Result<(), IncompleteHistory> {
        use pool_feed_w43_step::Opening;

        let Head::Open { genesis, .. } = next else { return Ok(()); };
        let opening = match &genesis.predecessor {
            Predecessor::Empty { opaque_root_digest } => Opening::Birth(feed_step::birth_predecessor_matches(
                matches!(proof, DurablePoint::Empty), *opaque_root_digest == cut.opaque_root_digest,
            )),
            Predecessor::Checkpoint(checkpoint) =>
                Opening::Checkpoint(proof.checkpoint().map(|held| held == checkpoint.as_ref())),
            Predecessor::Segment { .. } => Opening::Segment,
        };
        if pool_feed_w43_step::links(opening) { Ok(()) } else { Err(IncompleteHistory) }
    }

    fn links_hot_head(
        &self, previous: &SegmentGenesis, last: Option<VerifiedSeal>, next: &Head,
    ) -> std::result::Result<bool, IncompleteHistory> {
        let held = last.as_ref().filter(|seal| seal.end().segment == previous.id()).map(VerifiedSeal::seal);
        let point = match next {
            Head::Open { genesis, .. } if matches!(&genesis.predecessor, Predecessor::Segment { .. }) => {
                return self.links_roll(previous, held, genesis);
            }
            Head::Open { .. } => return Err(IncompleteHistory),
            Head::Sealed { .. } | Head::Ended { .. } => next.checkpoint()
                .filter(|cp| cp.genesis().id() == previous.id()).map(|cp| (cp.through, cp.chain)),
        };
        match point {
            Some((through, chain)) => check_hot_point(held, previous, through, chain),
            None => Ok(true),
        }
    }

    fn links_roll(
        &self, previous: &SegmentGenesis, held: Option<&BatchSeal>, genesis: &SegmentGenesis,
    ) -> std::result::Result<bool, IncompleteHistory> {
        match genesis.continuation_of(previous, held, Some(self.log.verifier.as_ref())) {
            Ok(end) => check_hot_point(held, previous, end.last, end.chain),
            Err(ContinuityRefusal::HeldBehind) => Ok(false),
            Err(_) => Err(IncompleteHistory),
        }
    }

    pub fn links_head(
        &self, previous: Option<Head>, last: Option<VerifiedSeal>, next: &Head, is_lost: bool,
    ) -> std::result::Result<bool, IncompleteHistory> {
        if is_lost { return Ok(true); }
        let seal_bound = last.as_ref().map(VerifiedSeal::seal).map(|seal| cursor_step::seal_bound(seal.commit.0, seal.last.0));
        match &previous {
            Some(Head::Sealed { cut, proof }) => {
                Self::links_sealed_to_closed(cut, proof, next)?;
                Self::links_sealed_to_open(cut, proof, next)?;
            }
            Some(Head::Open { genesis, .. }) => {
                if !self.links_hot_head(genesis, last, next)? {
                    return Ok(false);
                }
            }
            Some(Head::Ended { .. }) | None => {}
        }
        if !cursor_step::covers_bound(next.recorded().0, seal_bound) {
            return Err(IncompleteHistory);
        }
        Ok(true)
    }

    /// Refuses a seal that does not verify.
    pub fn verify_seal(&self, genesis: &SegmentGenesis, seal: &BatchSeal) -> ReadResult<VerifiedSeal> {
        self.verify_genesis(genesis)?;
        VerifiedSeal::verify(genesis, seal).map_err(|_| Cause::Corrupted)
    }

    pub async fn check_seal_step(
        &self,
        current: Option<Head>,
        prior: Option<VerifiedSeal>,
        genesis: &Arc<SegmentGenesis>,
        seal: &BatchSeal,
    ) -> ReadResult<SealStep> {
        let target = self.verify_seal(genesis, seal)?;
        let segment_id = target.end().segment;
        if let Some(step) = non_hot_seal_step(&current, segment_id, seal) {
            return Ok(step);
        }
        self.advance_hot_seal(prior, target, segment_id, genesis, seal).await
    }

    async fn advance_hot_seal(
        &self,
        prior: Option<VerifiedSeal>,
        target: VerifiedSeal,
        segment_id: rtdb_log::physical::SegmentId,
        genesis: &Arc<SegmentGenesis>,
        seal: &BatchSeal,
    ) -> ReadResult<SealStep> {
        let end = if let Some(held) = prior.filter(|held| held.end().segment == segment_id) {
            let step = advance::classify(&held, &target).map_err(|_| Cause::Corrupted)?;
            if step != SealStep::Wait { return Ok(step); }
            held.end()
        } else {
            match genesis_seal_end(genesis, seal)? {
                SealInit::Done(step) => return Ok(step),
                SealInit::Bridge(end) => end,
            }
        };
        self.bridge_seal_gap(end, target, genesis, seal).await
    }

    async fn bridge_seal_gap(
        &self,
        mut end: BatchEnd,
        target: VerifiedSeal,
        genesis: &Arc<SegmentGenesis>,
        seal: &BatchSeal,
    ) -> ReadResult<SealStep> {
        let log = self.log.database(log_address::database_id(genesis.log_ref.log));
        let segment = SegmentRef::new(genesis.as_ref().clone());
        loop {
            let page = match log.segments().seals_after(&segment, end.last, segment.genesis.last_allowed, 64).await {
                Ok(page) if page_step::gives_seals(page.len()) => page,
                Ok(_) | Err(Cause::NotFound | Cause::Trimmed { .. } | Cause::Punctured | Cause::Lapsed) => return Ok(SealStep::Wait),
                Err(error) => return Err(error),
            };
            end = advance::bridge(end, &target, &page, |candidate| VerifiedSeal::verify(genesis, candidate).is_ok())
                .ok_or(Cause::Corrupted)?;
            if end.last == seal.previous_last { return Ok(SealStep::Advance); }
        }
    }

    pub async fn current_head(&self, address: &DbRef) -> Result<HeadObservation> {
        let log = self.log.database(address.db);
        log.observe_head().await.map_err(rtdb_log::log_error)
    }

    /// How far a time this node reads can lie from the one a keeper stamps at the same moment, in microseconds.
    pub fn clock_spread_us(&self) -> i64 {
        let bounds = self.log.fleet_clock_bounds();
        position_step::spread_us(bounds.max_behind_us, bounds.max_ahead_us)
    }

    /// The last batch a keeper quorum holds committed in `genesis`'s segment, `None` when it holds none or was dropped.
    pub async fn segment_end(&self, genesis: &SegmentGenesis) -> Result<Option<BatchSeal>> {
        let log = self.log.database(log_address::database_id(genesis.log_ref.log));
        match log.segments().latest_seal(&SegmentRef::new(genesis.clone())).await {
            Ok(seal) => Ok(seal),
            Err(Cause::NotFound | Cause::Punctured | Cause::Lapsed | Cause::Trimmed { .. }) => Ok(None),
            Err(error) => Err(rtdb_log::log_error(error)),
        }
    }

    async fn read_time_window_page(
        log: &rtdb_log::database_scope::DatabaseLog,
        segment: &SegmentRef,
        from: Lsn,
        count: usize,
        through: Lsn,
    ) -> Result<Option<AcceptedPage>> {
        let page = match log.segments().read(segment, from, count).await {
            Ok(page) => page,
            Err(Cause::NotFound | Cause::Punctured | Cause::Lapsed | Cause::Trimmed { .. }) => return Ok(None),
            Err(error) => return Err(rtdb_log::log_anomaly(error)),
        };
        if feed_step::time_at_page_exact(page.from.0, from.0, page.records.len(), count) {
            return Ok(Some(page));
        }
        match log.segments().read(segment, through, 1).await {
            Ok(page) if position_step::holds_record(page.from.0, through.0, page.records.len()) => Ok(Some(page)),
            Ok(_) | Err(Cause::NotFound | Cause::Punctured | Cause::Lapsed | Cause::Trimmed { .. }) => Ok(None),
            Err(error) => Err(rtdb_log::log_anomaly(error)),
        }
    }

    fn scan_page_for_batch_time(
        log: &rtdb_log::database_scope::DatabaseLog,
        segment: &SegmentRef,
        page: AcceptedPage,
    ) -> Result<Option<i64>> {
        let segment = segment.clone();
        for (at, _) in page.records.iter().rev() {
            let frame = rtdb_log::segment_log::commitment::verify_opening(&segment, &page, *at, log.verifier.now().replication())?;
            if let rtdb_frame_evidence::frame_facts::FrameClock::Batch(time) = log.facts().clock(&frame)? {
                return Ok(Some(time.0));
            }
        }
        Ok(None)
    }

    pub async fn time_at(&self, genesis: &SegmentGenesis, before: Lsn, at: Lsn) -> Result<WatchTime> {
        let log = self.log.database(log_address::database_id(genesis.log_ref.log));
        let segment = SegmentRef::new(genesis.clone());
        let floor = position_step::scan_floor(before.0, genesis.predecessor_end().0);
        let mut through = at;
        while let Some((from, count)) = feed_step::time_at_window(floor, through.0) {
            let Some(page) = Self::read_time_window_page(&log, &segment, Lsn(from), count, through).await? else {
                return Ok(WatchTime::Missing);
            };
            through = Lsn(page_step::window_below(page.from.0));
            if let Some(time) = Self::scan_page_for_batch_time(&log, &segment, page)? {
                return Ok(WatchTime::Batch(time));
            }
        }
        Ok(if position_step::read_whole_span(before.0, floor) { WatchTime::NoBatch } else { WatchTime::Missing })
    }
}

fn check_hot_point(
    held: Option<&BatchSeal>,
    previous: &SegmentGenesis,
    through: Lsn,
    chain: [u8; 32],
) -> std::result::Result<bool, IncompleteHistory> {
    let (last, held_chain) = held.map_or_else(|| (previous.predecessor_end(), chain_base(previous.id())), |seal| (seal.last, seal.chain));
    page_step::hot_point(last.0, through.0, held_chain == chain).ok_or(IncompleteHistory)
}

enum SealInit {
    Done(SealStep),
    Bridge(BatchEnd),
}

fn non_hot_seal_step(
    current: &Option<Head>,
    segment_id: rtdb_log::physical::SegmentId,
    seal: &BatchSeal,
) -> Option<SealStep> {
    let is_lost_end = matches!(current, Some(Head::Ended { cause: EndCause::Lost { .. }, .. }));
    let is_hot_here = matches!(current, Some(Head::Open { segment, .. }) if *segment == segment_id);
    if position_step::still_writes(is_lost_end, is_hot_here) {
        return None;
    }
    let recorded_ge = cursor_step::recorded_seal(current.as_ref().map(|head| head.recorded().0), seal.last.0);
    Some(if feed_step::non_hot_seal_is_duplicate(is_lost_end, recorded_ge) {
        SealStep::Duplicate
    } else {
        SealStep::Wait
    })
}

fn genesis_seal_end(
    genesis: &Arc<SegmentGenesis>,
    seal: &BatchSeal,
) -> ReadResult<SealInit> {
    let initial = BatchEnd::genesis(genesis);
    match position_step::first_seal(seal.previous_last.0, initial.last.0, seal.previous == initial.chain) {
        position_step::FirstSeal::Follows => Ok(SealInit::Done(SealStep::Advance)),
        position_step::FirstSeal::Gap => Ok(SealInit::Bridge(initial)),
        position_step::FirstSeal::Conflicts => Err(Cause::Corrupted),
    }
}

pub enum WatchTime {
    Batch(i64),
    NoBatch,
    Missing,
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, VecDeque};

    use rtdb_log::physical::{EMPTY_CHAIN, Lsn};
    use rtdb_domain::placement::PoolId;
    use parking_lot::Mutex;

    use super::*;

    #[test]
    fn replay_charges_filtered_entries_and_rejects_impossible_counts() {
        assert_eq!(page_step::charge_page(4, 1, 3), Some(1));
        assert_eq!(page_step::charge_page(4, 4, 4), Some(0));
        assert_eq!(page_step::charge_page(4, 2, 1), None);
        assert_eq!(page_step::charge_page(4, 0, 5), None);
    }

    #[test]
    fn only_a_stationary_live_read_without_examinations_can_be_sampled() {
        use page_step::Stationary;
        assert!(matches!(page_step::stationary(0, false), Stationary::Sample));
        assert!(matches!(page_step::stationary(0, true), Stationary::Expired));
        assert!(matches!(page_step::stationary(1, false), Stationary::Examined));
        assert!(matches!(page_step::stationary(1, true), Stationary::Examined));
    }

    #[test]
    fn hot_point_waits_only_while_behind_and_requires_the_chain_at_the_cut() {
        assert_eq!(page_step::hot_point(3, 4, false), Some(false));
        assert_eq!(page_step::hot_point(4, 4, true), Some(true));
        assert_eq!(page_step::hot_point(4, 4, false), None);
        assert_eq!(page_step::hot_point(5, 4, true), None);
    }

    fn cut_at(through: u64) -> SealedCut { SealedCut { through: Lsn(through), chain: EMPTY_CHAIN, opaque_root_digest: [1; 32] } }

    fn sealed_at(through: u64) -> Head { Head::Sealed { cut: cut_at(through), proof: DurablePoint::Empty } }

    fn closed_at(cut: SealedCut, memo: Bytes) -> Head {
        Head::Ended { cut, cause: EndCause::Closed { proof: DurablePoint::Empty, last: None, held: None, memo } }
    }

    #[test]
    fn a_closing_of_a_sealed_head_keeps_its_cut() {
        let links = |next: &Head| PoolFeedVerifier::links_sealed_to_closed(&cut_at(5), &DurablePoint::Empty, next).is_ok();
        assert!(links(&closed_at(cut_at(5), Bytes::from_static(b"memo"))));
        assert!(!links(&closed_at(cut_at(6), Bytes::new())));
        assert!(!links(&closed_at(SealedCut { opaque_root_digest: [2; 32], ..cut_at(5) }, Bytes::new())));
    }

    #[test]
    fn an_ended_head_is_never_classified_without_how_it_ended() {
        for memo in [Bytes::new(), Bytes::from_static(b"memo")] {
            let head = closed_at(cut_at(5), memo);
            assert!(classify_head(&head, &HeadAnnex::default(), &FeedStanding::Serving, None).is_err());
            for end in [HeadEnd::Dropped, HeadEnd::Lost { successor: None }] {
                assert_eq!(
                    classify_head(&head, &HeadAnnex::default(), &FeedStanding::Ended(end.clone()), None).unwrap(),
                    FeedChangeKind::Ended(end),
                );
            }
        }
    }
}
