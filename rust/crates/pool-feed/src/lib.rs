//! The pool feed: which databases of a pool changed, and to what.
//!
//! [`PoolFeed`] pulls commits from each keeper and reads the heads they name ([`commits`]). [`FeedSubscription`] follows it
//! for one subscriber, and the scoped reader verifies each reported state.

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
use rtdb_log::{State, StorageRefusal};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
use rtdb_domain::placement::DbRef;
use rtdb_effects::actor::{Desk, Sources, drive_exclusive};
use rtdb_value::error::{Anomaly, Result, Retry};
use tokio_util::sync::CancellationToken;

pub mod commits;
pub use commits::{
    COMMIT_POLL_PERIOD, CommitSource, CommitWait, DatabasePage, FeedSelection, KeeperRoster, PoolFeed,
};
pub mod position;
pub use position::{FeedPosition, KeeperCursor, KeeperPoint};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod feed_step;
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

/// Only a matching terminal cell record may explain a closed database.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HeadEnd {
    Dropped,
    Decided { successor: DatabaseId, capture_digest: [u8; 32] },
    Lost { successor: Option<DatabaseId> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedChangeKind {
    Hot,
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
    Ended(HeadEnd),
}

fn head_shape(state: &State) -> feed_step::HeadShape {
    use feed_step::HeadShape;
    match state {
        State::Writing(_) => HeadShape::Hot,
        State::Parked { through, .. } => HeadShape::Cold(through.0),
        State::Closed { .. } => HeadShape::Closed,
        State::Lost { .. } => HeadShape::Lost,
    }
}

fn standing_tag(standing: &FeedStanding) -> feed_step::StandingTag<&HeadEnd> {
    use feed_step::StandingTag;
    match standing {
        FeedStanding::Serving => StandingTag::Serving,
        FeedStanding::Suspended => StandingTag::Suspended,
        FeedStanding::Resuming => StandingTag::Resuming,
        FeedStanding::Quarantined => StandingTag::Quarantined,
        FeedStanding::Ended(end @ HeadEnd::Lost { .. }) => StandingTag::Lost(end),
        FeedStanding::Ended(end @ (HeadEnd::Dropped | HeadEnd::Decided { .. })) => StandingTag::Ended(end),
    }
}

/// What the log and the standing of a database say together ([`feed_step::classify_head_step`]).
pub fn classify_head(state: &State, standing: &FeedStanding) -> Result<FeedChangeKind> {
    use feed_step::ClassifiedChange;
    let change = feed_step::classify_head_step(head_shape(state), standing_tag(standing))
        .ok_or_else(|| Anomaly::from_code(errors::POOL_FEED_CODEC, "The log and cell register disagree on the database end"))?;
    Ok(match change {
        ClassifiedChange::Ended(end) => FeedChangeKind::Ended(end.clone()),
        ClassifiedChange::Cold(through) => FeedChangeKind::Cold { through },
        ClassifiedChange::Hot => FeedChangeKind::Hot,
        ClassifiedChange::Quarantined => FeedChangeKind::Quarantined,
        ClassifiedChange::Suspended => FeedChangeKind::Suspended,
        ClassifiedChange::Resuming => FeedChangeKind::Resuming,
    })
}

/// One classified head change delivered in a [`FeedPage`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedChange {
    pub db: DbRef,
    pub feed_key: Bytes,
    pub head_version: u64,
    /// The epoch at which the last writer that had the seat opened. A roll of its log does not change it.
    pub writer_epoch: u64,
    pub state: State,
    pub through: Lsn,
    /// The low half of the id of the keeper that named the commit, and 0 for a head that was read without one.
    pub source_id: u64,
    /// Where the page of that keeper ended in its write-ahead log. Both only help to trace a change.
    pub source_seq: u64,
    pub kind: FeedChangeKind,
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
    KeeperRefused(StorageRefusal),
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
    Refused(StorageRefusal),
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
            Self::NotInScope => StorageRefusal::Unauthorized.anomaly(),
            Self::Refused(reason) => reason.anomaly(),
            Self::MalformedRequest => StorageRefusal::Invalid.anomaly(),
            Self::Corrupted => StorageRefusal::IntegrityFault.anomaly(),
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
            FeedPollError::KeeperRefused(StorageRefusal::Invalid) => FeedEnd::MalformedRequest,
            FeedPollError::KeeperRefused(StorageRefusal::Unauthorized) => FeedEnd::NotInScope,
            FeedPollError::KeeperRefused(StorageRefusal::IntegrityFault) => FeedEnd::Corrupted,
            FeedPollError::KeeperRefused(reason @ (StorageRefusal::Gone | StorageRefusal::Unsupported)) => FeedEnd::Refused(reason),
            FeedPollError::KeeperRefused(_) => return FeedNews::Refused,
        };
        self.broken = Some(end);
        FeedNews::Broken
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_pages_charge_the_commit_count_and_allow_sparse_wal_rows() {
        let max = page_step::request_size(usize::MAX, 128);
        assert_eq!(max, 128);
        assert_eq!(page_step::request_size(1, max), 1);
        assert!(page_step::admit_commits(1, 900, 128, max));
        assert!(page_step::admit_commits(1, 1, 0, max));
        assert!(!page_step::admit_commits(1, 0, 0, max));
        assert!(!page_step::admit_commits(1, 900, 129, max));
        assert_eq!(page_step::charge_commits(130, 128), 2);
        assert_eq!(page_step::charge_commits(1, 2), 0);
    }

    #[test]
    fn hot_point_waits_only_while_behind_and_requires_the_chain_at_the_cut() {
        assert_eq!(page_step::hot_point(3, 4, false), Some(false));
        assert_eq!(page_step::hot_point(4, 4, true), Some(true));
        assert_eq!(page_step::hot_point(4, 4, false), None);
        assert_eq!(page_step::hot_point(5, 4, true), None);
    }

    #[test]
    fn only_a_declared_loss_can_be_told_as_a_loss() {
        let lost = FeedStanding::Ended(HeadEnd::Lost { successor: None });
        let closed = State::Closed { through: Lsn(3) };
        let loss = State::Lost { through: Lsn(3) };
        assert!(classify_head(&closed, &lost).is_err());
        assert!(classify_head(&loss, &FeedStanding::Serving).is_err());
        assert!(classify_head(&loss, &FeedStanding::Ended(HeadEnd::Dropped)).is_err());
        assert_eq!(classify_head(&loss, &lost).unwrap(), FeedChangeKind::Ended(HeadEnd::Lost { successor: None }));
    }

    #[test]
    fn a_decided_end_keeps_the_successor_and_capture_digest() {
        let parked = State::Parked { through: Lsn(9), digest: [1; 32] };
        let end = HeadEnd::Decided { successor: DatabaseId([2; 16]), capture_digest: [3; 32] };
        assert_eq!(classify_head(&parked, &FeedStanding::Ended(end.clone())).unwrap(), FeedChangeKind::Ended(end));
    }

    #[test]
    fn a_dropped_database_is_told_while_its_log_is_still_parked() {
        let parked = State::Parked { through: Lsn(3), digest: [1; 32] };
        let closed = State::Closed { through: Lsn(3) };
        for state in [&parked, &closed] {
            assert_eq!(classify_head(state, &FeedStanding::Ended(HeadEnd::Dropped)).unwrap(), FeedChangeKind::Ended(HeadEnd::Dropped));
        }
        assert!(classify_head(&closed, &FeedStanding::Serving).is_err());
        assert_eq!(classify_head(&parked, &FeedStanding::Serving).unwrap(), FeedChangeKind::Cold { through: 3 });
    }
}
