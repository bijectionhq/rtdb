use std::sync::atomic::{AtomicUsize, Ordering};

use rtdb_log::{CommitHint, CommitPage, FeedCursor, State, StoreId};
use rtdb_storage_encoding::coord::DatabaseId;
use parking_lot::Mutex;
use rtdb_domain::placement::{PoolId, Scope};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::{COMMIT_WAIT, FeedChangeKind, FeedEnd, FeedSubscription, SubscriptionConfig};

use super::*;

const A: Uuid = Uuid::from_u128(1);
const B: Uuid = Uuid::from_u128(2);
const C: Uuid = Uuid::from_u128(3);
const FIRST: SourceId = SourceId(11);
const SECOND: SourceId = SourceId(12);

/// One keeper's write-ahead log of the pool: rows with or without a commit, numbered from 1.
struct Keeper {
    store: u128,
    /// The rows up to this one are gone.
    trimmed: u64,
    rows: Vec<Option<(Uuid, u64)>>,
    refuses: Option<StorageRefusal>,
}

impl Keeper {
    fn page(&self, source: SourceId, since: u64, max: u32) -> std::result::Result<CommitPage, StorageRefusal> {
        if let Some(cause) = &self.refuses {
            return Err(cause.clone());
        }
        let end = self.rows.len() as u64;
        let from = if since < self.trimmed || since > end { self.trimmed } else { since };
        let start = FeedCursor { source, store: StoreId(self.store), sequence: from };
        let mut page = CommitPage { from: start, next: start, hints: Vec::new() };
        for (at, row) in (1..).zip(&self.rows).filter(|(at, _)| *at > from) {
            if let Some((db, end)) = row {
                if page.hints.len() == max as usize {
                    break;
                }
                page.hints.push(CommitHint { database: DatabaseId(db.into_bytes()), through: Lsn(*end) });
            }
            page.next.sequence = at;
        }
        Ok(page)
    }
}

struct Pool {
    keepers: Mutex<BTreeMap<SourceId, Keeper>>,
    complete: Mutex<bool>,
    /// The feed key and the head version of each database.
    heads: Mutex<BTreeMap<Uuid, (&'static [u8], u64)>>,
    asked_keys: Mutex<Vec<Uuid>>,
    unread: Mutex<Option<Anomaly>>,
    pause: Mutex<Option<Arc<Notify>>>,
    pause_keys: Mutex<Option<Arc<Notify>>>,
    pause_pages: Mutex<Option<Arc<Notify>>>,
    observed: Mutex<Vec<(Uuid, Option<Lsn>)>>,
    reads: AtomicUsize,
}

impl Pool {
    fn new(keepers: &[SourceId], heads: &[(Uuid, &'static [u8])]) -> Arc<Self> {
        Arc::new(Self {
            keepers: Mutex::new(keepers.iter().map(|keeper| {
                (*keeper, Keeper { store: keeper.0, trimmed: 0, rows: Vec::new(), refuses: None })
            }).collect()),
            complete: Mutex::new(true),
            heads: Mutex::new(heads.iter().map(|(db, key)| (*db, (*key, 0))).collect()),
            asked_keys: Mutex::new(Vec::new()),
            unread: Mutex::new(None),
            pause: Mutex::new(None),
            pause_keys: Mutex::new(None),
            pause_pages: Mutex::new(None),
            observed: Mutex::new(Vec::new()),
            reads: AtomicUsize::new(0),
        })
    }

    /// Commits in `db`, on each of `keepers`.
    fn commit(&self, keepers: &[SourceId], db: Uuid) {
        let version = {
            let mut heads = self.heads.lock();
            let head = heads.get_mut(&db).unwrap();
            head.1 += 1;
            head.1
        };
        for keeper in keepers {
            self.with(*keeper, |held| held.rows.push(Some((db, version))));
        }
    }

    fn with(&self, keeper: SourceId, change: impl FnOnce(&mut Keeper)) {
        change(self.keepers.lock().get_mut(&keeper).unwrap());
    }

    fn observed(&self) -> Vec<Uuid> { std::mem::take(&mut *self.observed.lock()).into_iter().map(|(db, _)| db).collect() }

    fn pause_heads(&self) { *self.pause.lock() = Some(Arc::new(Notify::new())); }

    fn release_heads(&self) { self.pause.lock().take().unwrap().notify_waiters(); }
}

#[async_trait]
impl CommitSource for Pool {
    async fn keepers(&self) -> Result<KeeperRoster> {
        Ok(KeeperRoster { keepers: self.keepers.lock().keys().copied().collect(), complete: *self.complete.lock() })
    }

    async fn read_commits(&self, keeper: SourceId, since: u64, max: u32) -> std::result::Result<CommitPage, StorageRefusal> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let pause = self.pause_pages.lock().clone();
        if let Some(pause) = pause {
            pause.notified().await;
        }
        self.keepers.lock().get(&keeper).ok_or(StorageRefusal::Transient)?.page(keeper, since, max)
    }

    async fn feed_key(&self, db: Uuid) -> Result<Option<Bytes>> {
        self.asked_keys.lock().push(db);
        let pause = self.pause_keys.lock().clone();
        if let Some(pause) = pause { pause.notified().await; }
        Ok(self.heads.lock().get(&db).map(|(key, _)| Bytes::from_static(key)))
    }

    async fn databases(&self, after: Option<Uuid>, limit: usize) -> Result<DatabasePage> {
        let mut rest: Vec<Uuid> = self.heads.lock().keys().copied().filter(|db| after.is_none_or(|after| after < *db)).collect();
        let more = rest.len() > limit;
        rest.truncate(limit);
        Ok(DatabasePage { databases: rest, more })
    }

    async fn observe(&self, db: Uuid, feed_key: Bytes, claim: Option<Lsn>) -> Result<Option<FeedChange>> {
        self.observed.lock().push((db, claim));
        let pause = self.pause.lock().clone();
        if let Some(pause) = pause {
            pause.notified().await;
        }
        if let Some(error) = self.unread.lock().clone() {
            return Err(error);
        }
        let Some((_, version)) = self.heads.lock().get(&db).copied() else { return Ok(None) };
        Ok(Some(FeedChange {
            db: Scope {
                cell: "cell".to_owned().try_into().unwrap(),
                pool: PoolId::new("domain".to_owned().try_into().unwrap(), "pool".to_owned().try_into().unwrap()),
            }.db(db),
            feed_key,
            head_version: version,
            writer_epoch: 1,
            state: State::Parked { through: Lsn(version), digest: [1; 32] },
            through: Lsn(version),
            source_id: 0,
            source_seq: 0,
            kind: FeedChangeKind::Cold { through: version },
            birth: None,
        }))
    }
}

fn everything() -> FeedSelection { FeedSelection::Intervals(vec![FeedInterval { start: Vec::new(), end: None }]) }

fn told(page: &FeedPage) -> Vec<(Uuid, u64)> { page.changes.iter().map(|change| (change.db.db, change.head_version)).collect() }

/// Reads pages until one says that nothing is left.
async fn drain(feed: &PoolFeed, selection: &FeedSelection, position: &FeedPosition, limit: usize) -> (Vec<(Uuid, u64)>, FeedPosition) {
    let mut position = position.clone();
    let mut all = Vec::new();
    for _ in 0..100 {
        let page = feed.read_page(selection, Some(&position), limit).await.unwrap();
        assert!(page.changes.len() <= limit);
        all.extend(told(&page));
        position = page.position;
        if page.end == FeedPageEnd::CaughtUp {
            return (all, position);
        }
    }
    panic!("the feed never catches up");
}

#[tokio::test]
async fn a_new_reader_starts_after_the_commits_that_the_keepers_hold() {
    let pool = Pool::new(&[FIRST, SECOND], &[(A, b"a"), (B, b"b")]);
    for _ in 0..300 {
        pool.commit(&[FIRST, SECOND], A);
    }
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let start = feed.lookup().await.unwrap();
    let nothing = feed.read_page(&everything(), Some(&start), 10).await.unwrap();
    assert_eq!((told(&nothing), nothing.end), (vec![], FeedPageEnd::CaughtUp));
    pool.commit(&[FIRST, SECOND], B);
    let page = feed.read_page(&everything(), Some(&start), 10).await.unwrap();
    assert_eq!(told(&page), vec![(B, 1)], "two keepers name one commit, and it is told once");
}

#[tokio::test]
async fn a_commit_that_one_keeper_names_is_told_as_the_log_shows_it() {
    let pool = Pool::new(&[FIRST, SECOND], &[(A, b"a")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let start = feed.lookup().await.unwrap();
    pool.with(SECOND, |keeper| keeper.rows.push(Some((A, 900))));
    let page = feed.read_page(&everything(), Some(&start), 10).await.unwrap();
    assert_eq!(told(&page), vec![(A, 0)], "no quorum holds what this keeper names");
    assert_eq!((page.changes[0].source_id, page.changes[0].source_seq), (12, 1));
}

#[tokio::test]
async fn a_feed_tells_only_the_databases_of_its_selection() {
    let pool = Pool::new(&[FIRST], &[(A, b"a"), (B, b"b")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let start = feed.lookup().await.unwrap();
    pool.commit(&[FIRST], A);
    pool.commit(&[FIRST], B);
    pool.with(FIRST, |keeper| keeper.rows.push(Some((Uuid::from_u128(99), 1))));
    let key_b = FeedSelection::Intervals(vec![FeedInterval { start: b"b".to_vec(), end: None }]);
    for selection in [key_b, FeedSelection::Database(B)] {
        assert_eq!(drain(&feed, &selection, &start, 10).await.0, vec![(B, 1)]);
        assert_eq!(pool.observed(), vec![B]);
    }
}

#[test]
fn a_missing_feed_key_is_unselected_but_a_failed_lookup_stays_unread() {
    assert_eq!(page_step::key_selected::<u8>(Ok(None)), Ok(false));
    for selected in [false, true] {
        assert_eq!(page_step::key_selected::<u8>(Ok(Some(selected))), Ok(selected));
    }
    assert_eq!(page_step::key_selected(Err(7)), Err(7));
}

#[tokio::test]
async fn a_poll_reads_each_relevant_birth_once_in_database_order() {
    let pool = Pool::new(&[FIRST], &[(A, b"a"), (B, b"b"), (C, b"c")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let start = feed.lookup().await.unwrap();
    for db in [C, B, B, C] {
        pool.commit(&[FIRST], db);
    }
    let mut at = start.clone();
    assert!(!page_step::is_due(feed.poll_once(&FeedSelection::Database(A), &mut at).await.unwrap()));
    assert!(pool.asked_keys.lock().is_empty());
    assert_eq!(at.cursors()[0].since(), 4);
    assert_eq!(start.cursors()[0].since(), 0);
    let mut at = start.clone();
    assert!(page_step::is_due(feed.poll_once(&FeedSelection::Database(C), &mut at).await.unwrap()));
    assert_eq!(&*pool.asked_keys.lock(), &[C]);
    assert_eq!(at, start);
    pool.asked_keys.lock().clear();
    let only_c = FeedSelection::Intervals(vec![FeedInterval { start: b"c".to_vec(), end: None }]);
    assert!(page_step::is_due(feed.poll_once(&only_c, &mut at).await.unwrap()));
    assert_eq!(&*pool.asked_keys.lock(), &[B, C]);
    assert_eq!(at, start);
}

#[tokio::test]
async fn waiting_subscribers_share_birth_reads_at_the_latest_claim_and_filter_independently() {
    let pool = Pool::new(&[FIRST], &[(A, b"a")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let start = feed.lookup().await.unwrap();
    let matches = FeedSelection::Database(A);
    let outside = FeedSelection::Intervals(vec![FeedInterval { start: b"b".to_vec(), end: None }]);
    let (mut selected, mut skipped, mut later) = (start.clone(), start.clone(), start.clone());
    pool.commit(&[FIRST], A);
    pool.commit(&[FIRST], A);
    *pool.pause_keys.lock() = Some(Arc::new(Notify::new()));
    let mut first = Box::pin(feed.poll_once(&matches, &mut selected));
    let mut second = Box::pin(feed.poll_once(&outside, &mut skipped));
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    assert_eq!(&*pool.asked_keys.lock(), &[A]);
    pool.commit(&[FIRST], A);
    let mut next = Box::pin(feed.poll_once(&matches, &mut later));
    assert!(futures::poll!(&mut next).is_pending());
    assert_eq!(&*pool.asked_keys.lock(), &[A, A]);
    pool.pause_keys.lock().take().unwrap().notify_waiters();
    assert!(matches!(first.await.unwrap(), Poll::Due));
    assert!(matches!(second.await.unwrap(), Poll::More));
    assert!(matches!(next.await.unwrap(), Poll::Due));
    assert_eq!(selected, start);
    assert_eq!(skipped.cursors()[0].since(), 2);
    assert_eq!(later, start);
    assert!(feed.source.births.is_empty());
    assert!(matches!(feed.poll_once(&matches, &mut later).await.unwrap(), Poll::Due));
    assert_eq!(&*pool.asked_keys.lock(), &[A, A, A]);
}

#[tokio::test]
async fn identical_keeper_questions_share_hints_but_check_each_store_separately() {
    let pool = Pool::new(&[FIRST, SECOND], &[(A, b"a")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let first = KeeperCursor { keeper: FIRST, point: KeeperPoint::Joined };
    let moved = KeeperCursor { keeper: FIRST, point: KeeperPoint::At { store: StoreId(99), wal_seq: 0 } };
    let later = KeeperCursor { keeper: FIRST, point: KeeperPoint::At { store: StoreId(FIRST.0), wal_seq: 1 } };
    let second = KeeperCursor { keeper: SECOND, point: KeeperPoint::Joined };
    pool.commit(&[FIRST, SECOND], A);
    pool.commit(&[FIRST], A);
    *pool.pause_pages.lock() = Some(Arc::new(Notify::new()));
    let mut same = Box::pin(feed.read_commits(&first, 128));
    let mut other_store = Box::pin(feed.read_commits(&moved, usize::MAX));
    let mut other_source = Box::pin(feed.read_commits(&second, 128));
    let mut other_limit = Box::pin(feed.read_commits(&first, 1));
    let mut other_place = Box::pin(feed.read_commits(&later, 128));
    assert!(futures::poll!(&mut same).is_pending());
    assert!(futures::poll!(&mut other_store).is_pending());
    assert!(futures::poll!(&mut other_source).is_pending());
    assert!(futures::poll!(&mut other_limit).is_pending());
    assert!(futures::poll!(&mut other_place).is_pending());
    assert_eq!(pool.reads.load(Ordering::Relaxed), 4);
    pool.pause_pages.lock().take().unwrap().notify_waiters();
    let page = same.await.unwrap();
    assert!(Arc::ptr_eq(&page, &other_store.await.unwrap()));
    assert!(first.is_continued_by(&page));
    assert!(!moved.is_continued_by(&page));
    assert_eq!(page.hints.len(), 2);
    assert_eq!(other_source.await.unwrap().from.source, SECOND);
    assert_eq!(other_limit.await.unwrap().hints.len(), 1);
    assert_eq!(other_place.await.unwrap().from.sequence, 1);
    assert!(feed.source.pages.is_empty());
    pool.commit(&[FIRST], A);
    assert_eq!(feed.read_commits(&first, 128).await.unwrap().hints.len(), 3);
}

#[tokio::test(start_paused = true)]
async fn staggered_waits_share_one_end_until_the_poll_boundary_but_pages_stay_fresh() {
    let pool = Pool::new(&[FIRST], &[(A, b"a")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let mut at = feed.lookup().await.unwrap();
    let start = at.clone();
    assert!(matches!(feed.poll_once(&everything(), &mut at).await.unwrap(), Poll::Quiet));
    let reads = pool.reads.load(Ordering::Relaxed);
    pool.commit(&[FIRST], A);
    tokio::time::advance(Duration::from_millis(249)).await;
    assert!(matches!(feed.poll_once(&FeedSelection::Database(A), &mut at).await.unwrap(), Poll::Quiet));
    assert_eq!(pool.reads.load(Ordering::Relaxed), reads);
    assert_eq!(told(&feed.read_page(&everything(), Some(&start), 10).await.unwrap()), vec![(A, 1)]);
    let reads = pool.reads.load(Ordering::Relaxed);
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(matches!(feed.poll_once(&everything(), &mut at).await.unwrap(), Poll::Due));
    assert_eq!(pool.reads.load(Ordering::Relaxed), reads + 1);
    assert_eq!(at, start);
}

#[tokio::test(start_paused = true)]
async fn a_late_waiter_cannot_renew_an_in_flight_end_when_the_first_waiter_leaves() {
    let pool = Pool::new(&[FIRST], &[(A, b"a")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let cursor = feed.lookup().await.unwrap().cursors()[0];
    let reads = pool.reads.load(Ordering::Relaxed);
    *pool.pause_pages.lock() = Some(Arc::new(Notify::new()));
    let mut early = Box::pin(feed.read_for_wait(&cursor));
    assert!(futures::poll!(&mut early).is_pending());
    tokio::time::advance(Duration::from_millis(200)).await;
    let mut late = Box::pin(feed.read_for_wait(&cursor));
    assert!(futures::poll!(&mut late).is_pending());
    drop(early);
    pool.pause_pages.lock().take().unwrap().notify_waiters();
    let end = late.await.unwrap();
    assert_eq!(pool.reads.load(Ordering::Relaxed), reads + 1);
    pool.commit(&[FIRST], A);
    tokio::time::advance(Duration::from_millis(49)).await;
    assert!(Arc::ptr_eq(&end, &feed.read_for_wait(&cursor).await.unwrap()));
    tokio::time::advance(Duration::from_millis(1)).await;
    let next = feed.read_for_wait(&cursor).await.unwrap();
    assert_eq!(next.hints.len(), 1);
    assert_eq!(pool.reads.load(Ordering::Relaxed), reads + 2);
}

#[tokio::test(start_paused = true)]
async fn only_the_same_store_and_position_can_reuse_a_confirmed_end() {
    let pool = Pool::new(&[FIRST], &[]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let cursor = feed.lookup().await.unwrap().cursors()[0];
    pool.with(FIRST, |keeper| keeper.rows.push(None));
    let advanced = feed.read_for_wait(&cursor).await.unwrap();
    assert!(advanced.hints.is_empty());
    assert!(!advanced.is_current());
    assert!(feed.ends().pages.is_empty());
    let next = KeeperCursor { keeper: FIRST, point: KeeperPoint::At { store: advanced.next.store, wal_seq: 1 } };
    let end = feed.read_for_wait(&next).await.unwrap();
    assert!(Arc::ptr_eq(&end, &feed.read_for_wait(&next).await.unwrap()));
    let moved = KeeperCursor { keeper: FIRST, point: KeeperPoint::At { store: StoreId(99), wal_seq: 1 } };
    pool.with(FIRST, |keeper| keeper.refuses = Some(StorageRefusal::Transient));
    for asking in [cursor, moved, KeeperCursor { keeper: FIRST, point: KeeperPoint::Joined }] {
        assert!(matches!(feed.read_for_wait(&asking).await, Err(StorageRefusal::Transient)));
    }
    tokio::time::advance(COMMIT_POLL_PERIOD).await;
    assert!(matches!(feed.read_for_wait(&next).await, Err(StorageRefusal::Transient)));
    assert!(feed.ends().pages.is_empty());
    pool.with(FIRST, |keeper| keeper.refuses = None);
    assert!(feed.read_for_wait(&next).await.unwrap().is_current());
}

#[test]
fn only_a_distinct_reply_started_no_earlier_can_reset_the_poll_period() {
    assert!(page_step::keep_end(true, false));
    assert!(page_step::keep_end(false, true));
    assert!(page_step::keep_end(true, true));
    assert!(!page_step::keep_end(false, false));
    let period = COMMIT_POLL_PERIOD.as_nanos();
    assert!(page_step::fresh_end(period - 1, period));
    assert!(!page_step::fresh_end(period, period));
}

#[test]
fn a_gap_a_hint_or_an_unbound_caller_never_counts_as_a_reusable_end() {
    assert!(page_step::confirmed_end(true, 0, true));
    assert!(!page_step::confirmed_end(false, 0, true));
    assert!(!page_step::confirmed_end(true, 1, true));
    assert!(!page_step::confirmed_end(true, 0, false));
    assert!(page_step::reuse_end(false, true, true));
    assert!(!page_step::reuse_end(true, true, true));
    assert!(!page_step::reuse_end(false, false, true));
    assert!(!page_step::reuse_end(false, true, false));
}

#[tokio::test]
async fn subscribers_share_the_complete_change_vector_only_while_the_read_is_pending() {
    let pool = Pool::new(&[FIRST], &[(A, b"a"), (B, b"b")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let start = feed.lookup().await.unwrap();
    let selection = everything();
    pool.commit(&[FIRST], A);
    pool.commit(&[FIRST], B);
    pool.pause_heads();
    let mut first = Box::pin(feed.read_page(&selection, Some(&start), 10));
    let mut second = Box::pin(feed.read_page(&selection, Some(&start), 10));
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    assert_eq!(pool.observed(), vec![A, B]);
    assert_eq!(&*pool.asked_keys.lock(), &[A, B]);
    pool.release_heads();
    let first = first.await.unwrap();
    assert!(feed.source.heads.is_empty());
    assert!(feed.batches.is_empty());
    let fresh = feed.read_page(&selection, Some(&start), 10).await.unwrap();
    assert_eq!(pool.observed(), vec![A, B]);
    let second = second.await.unwrap();
    let slice: &[FeedChange] = &first.changes;
    assert_eq!(told(&second), vec![(A, 1), (B, 1)]);
    assert!(std::ptr::eq(slice, &*second.changes));
    assert!(!std::ptr::eq(slice, &*fresh.changes));
    assert_eq!(first, second);
    assert_eq!((&first.changes).into_iter().count(), 2);
}

#[tokio::test]
async fn different_selections_share_only_the_head_of_the_same_commit() {
    let pool = Pool::new(&[FIRST], &[(A, b"a"), (B, b"b")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let start = feed.lookup().await.unwrap();
    let all = everything();
    let only_a = FeedSelection::Database(A);
    pool.commit(&[FIRST], A);
    pool.commit(&[FIRST], B);
    pool.pause_heads();
    let mut both = Box::pin(feed.read_page(&all, Some(&start), 10));
    let mut prefix = Box::pin(feed.read_page(&only_a, Some(&start), 1));
    assert!(futures::poll!(&mut both).is_pending());
    assert!(futures::poll!(&mut prefix).is_pending());
    assert_eq!(&*pool.observed.lock(), &[(A, Some(Lsn(1))), (B, Some(Lsn(1)))]);
    pool.commit(&[FIRST], A);
    let mut later = Box::pin(feed.read_page(&only_a, Some(&start), 10));
    assert!(futures::poll!(&mut later).is_pending());
    assert_eq!(pool.observed.lock().last(), Some(&(A, Some(Lsn(2)))));
    pool.release_heads();
    let prefix = prefix.await.unwrap();
    let both = both.await.unwrap();
    let later = later.await.unwrap();
    assert_eq!(told(&prefix), vec![(A, 2)]);
    assert_eq!(told(&both), vec![(A, 2), (B, 1)]);
    assert_eq!([prefix.changes[0].source_seq, both.changes[0].source_seq, later.changes[0].source_seq], [1, 2, 3]);
    assert_eq!(prefix.position.cursors()[0].since(), 1);
    assert_eq!(both.position.cursors()[0].since(), 2);
    assert_eq!(later.position.cursors()[0].since(), 3);
}

#[tokio::test]
async fn subscribers_can_retry_a_failed_batch_from_the_same_position() {
    let pool = Pool::new(&[FIRST], &[(A, b"a")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let start = feed.lookup().await.unwrap();
    let selection = everything();
    pool.commit(&[FIRST], A);
    pool.pause_heads();
    let mut first = Box::pin(feed.read_page(&selection, Some(&start), 10));
    let mut second = Box::pin(feed.read_page(&selection, Some(&start), 10));
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    let error = Anomaly::from_code(errors::UNAVAILABLE, "no register");
    *pool.unread.lock() = Some(error.clone());
    pool.release_heads();
    assert_eq!(first.await, Err(FeedPollError::Unread(error.clone())));
    assert!(feed.source.heads.is_empty());
    assert!(feed.batches.is_empty());
    *pool.unread.lock() = None;
    let retry = feed.read_page(&selection, Some(&start), 10).await.unwrap();
    assert_eq!(told(&retry), vec![(A, 1)]);
    assert_eq!(second.await, Err(FeedPollError::Unread(error)));
    assert_eq!(pool.observed(), vec![A, A]);
}

#[tokio::test]
async fn unclaimed_gap_reads_never_share_an_earlier_observation() {
    let pool = Pool::new(&[FIRST], &[(A, b"a")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let mut start = feed.lookup().await.unwrap();
    start.owe_heads();
    let selection = everything();
    pool.pause_heads();
    let mut first = Box::pin(feed.read_page(&selection, Some(&start), 1));
    let mut second = Box::pin(feed.read_page(&selection, Some(&start), 1));
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    assert_eq!(&*pool.observed.lock(), &[(A, None), (A, None)]);
    assert!(feed.source.heads.is_empty());
    assert!(feed.batches.is_empty());
    pool.release_heads();
    assert_eq!(told(&first.await.unwrap()), vec![(A, 0)]);
    assert_eq!(told(&second.await.unwrap()), vec![(A, 0)]);
}

#[tokio::test]
async fn cancellation_releases_a_read_only_after_its_last_subscriber_leaves() {
    let pool = Pool::new(&[FIRST], &[(A, b"a")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let start = feed.lookup().await.unwrap();
    let selection = everything();
    pool.commit(&[FIRST], A);
    pool.pause_heads();
    let read = || Box::pin(feed.read_page(&selection, Some(&start), 10));
    let mut first = read();
    let mut second = read();
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    drop(first);
    assert!(!feed.source.heads.is_empty());
    assert!(!feed.batches.is_empty());
    drop(second);
    assert!(feed.source.heads.is_empty());
    assert!(feed.batches.is_empty());
    let mut retry = read();
    let mut survivor = read();
    assert!(futures::poll!(&mut retry).is_pending());
    assert!(futures::poll!(&mut survivor).is_pending());
    drop(retry);
    pool.release_heads();
    assert_eq!(told(&survivor.await.unwrap()), vec![(A, 1)]);
    assert_eq!(pool.observed(), vec![A, A]);
}

#[tokio::test]
async fn a_gap_reads_every_head_of_the_pool() {
    let pool = Pool::new(&[FIRST, SECOND], &[(A, b"a"), (B, b"b"), (C, b"c")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let start = feed.lookup().await.unwrap();
    pool.commit(&[FIRST, SECOND], C);
    for keeper in [FIRST, SECOND] {
        pool.with(keeper, |held| held.trimmed = held.rows.len() as u64);
    }
    for limit in [1, 2, 10] {
        assert_eq!(drain(&feed, &everything(), &start, limit).await.0, vec![(A, 0), (B, 0), (C, 1)], "in pages of {limit}");
    }
    pool.observed();
    assert_eq!(drain(&feed, &FeedSelection::Database(C), &start, 1).await.0, vec![(C, 1)]);
    assert_eq!(pool.observed(), vec![C], "one database is one head to read");
}

#[tokio::test]
async fn another_store_of_a_keeper_is_a_gap() {
    let pool = Pool::new(&[FIRST], &[(A, b"a"), (B, b"b")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let start = feed.lookup().await.unwrap();
    pool.commit(&[FIRST], B);
    pool.with(FIRST, |keeper| (keeper.store, keeper.rows) = (90, Vec::new()));
    assert_eq!(drain(&feed, &everything(), &start, 10).await.0, vec![(A, 0), (B, 1)]);
}

#[tokio::test]
async fn a_second_gap_reads_again_what_the_first_one_read() {
    let pool = Pool::new(&[FIRST], &[(A, b"a"), (B, b"b"), (C, b"c")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let start = feed.lookup().await.unwrap();
    pool.commit(&[FIRST], A);
    pool.with(FIRST, |keeper| keeper.trimmed = 1);
    let page = feed.read_page(&everything(), Some(&start), 2).await.unwrap();
    assert_eq!((told(&page), page.end), (vec![(A, 1), (B, 0)], FeedPageEnd::More));
    pool.commit(&[FIRST], A);
    pool.with(FIRST, |keeper| keeper.trimmed = 2);
    assert_eq!(drain(&feed, &everything(), &page.position, 2).await.0, vec![(C, 0), (A, 2), (B, 0)]);
}

#[tokio::test]
async fn a_keeper_that_joins_is_read_from_its_first_row_and_one_that_leaves_is_read_no_more() {
    let pool = Pool::new(&[FIRST], &[(A, b"a"), (B, b"b")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let start = feed.lookup().await.unwrap();
    let whole = Keeper { store: 1, trimmed: 0, rows: vec![], refuses: None };
    pool.keepers.lock().insert(SECOND, whole);
    pool.commit(&[SECOND], A);
    let (changes, position) = drain(&feed, &everything(), &start, 10).await;
    assert_eq!(changes, vec![(A, 1)]);

    let gone = pool.keepers.lock().remove(&SECOND).unwrap();
    assert_eq!(gone.rows.len(), 1);
    *pool.complete.lock() = false;
    let page = feed.read_page(&everything(), Some(&position), 10).await.unwrap();
    assert_eq!(page.position.cursors().len(), 2, "an unfinished roster dismisses no keeper");
    *pool.complete.lock() = true;
    let (changes, position) = drain(&feed, &everything(), &position, 10).await;
    assert_eq!(changes, vec![(A, 1), (B, 0)], "what the keeper named last is not known");
    assert_eq!(position.cursors().len(), 1);
}

#[tokio::test]
async fn one_keeper_that_refuses_does_not_stop_the_feed() {
    let pool = Pool::new(&[FIRST, SECOND], &[(A, b"a")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let start = feed.lookup().await.unwrap();
    pool.with(FIRST, |keeper| keeper.refuses = Some(StorageRefusal::IntegrityFault));
    pool.commit(&[SECOND], A);
    let page = feed.read_page(&everything(), Some(&start), 10).await.unwrap();
    assert_eq!((told(&page), page.end), (vec![(A, 1)], FeedPageEnd::CaughtUp));
    pool.with(SECOND, |keeper| keeper.refuses = Some(StorageRefusal::Transient));
    assert_eq!(
        feed.read_page(&everything(), Some(&start), 10).await,
        Err(FeedPollError::KeeperRefused(StorageRefusal::Transient)), "that keeper may answer later",
    );
}

#[tokio::test]
async fn every_keeper_gets_a_turn_on_pages_smaller_than_the_roster() {
    let pool = Pool::new(&[FIRST, SECOND], &[(A, b"a"), (B, b"b")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let start = feed.lookup().await.unwrap();
    for _ in 0..3 {
        pool.commit(&[FIRST], A);
        pool.commit(&[SECOND], B);
    }
    let first = feed.read_page(&everything(), Some(&start), 1).await.unwrap();
    let second = feed.read_page(&everything(), Some(&first.position), 1).await.unwrap();
    assert_eq!([told(&first), told(&second)], [vec![(A, 3)], vec![(B, 3)]]);
}

#[tokio::test]
async fn a_head_that_cannot_be_read_leaves_its_commit_to_the_next_page() {
    let pool = Pool::new(&[FIRST], &[(A, b"a")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let start = feed.lookup().await.unwrap();
    pool.commit(&[FIRST], A);
    let error = Anomaly::from_code(errors::UNAVAILABLE, "no register");
    *pool.unread.lock() = Some(error.clone());
    assert_eq!(feed.read_page(&everything(), Some(&start), 10).await, Err(FeedPollError::Unread(error)));
    *pool.unread.lock() = None;
    assert_eq!(told(&feed.read_page(&everything(), Some(&start), 10).await.unwrap()), vec![(A, 1)]);
}

#[tokio::test(start_paused = true)]
async fn a_wait_moves_past_other_databases_and_past_no_commit_of_its_own() {
    let pool = Pool::new(&[FIRST], &[(A, b"a"), (B, b"b")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let selection = FeedSelection::Database(B);
    let mut position = feed.lookup().await.unwrap();
    pool.commit(&[FIRST], A);
    assert_eq!(feed.await_commit(&selection, &mut position, Duration::from_secs(1)).await, Ok(CommitWait::Elapsed));
    let past = KeeperPoint::At { store: StoreId(FIRST.0), wal_seq: 1 };
    assert_eq!(position.cursors(), &[KeeperCursor { keeper: FIRST, point: past }]);
    pool.commit(&[FIRST], B);
    assert_eq!(feed.await_commit(&selection, &mut position, Duration::from_secs(1)).await, Ok(CommitWait::Due));
    assert_eq!(position.cursors()[0].point, past);
    assert_eq!(told(&feed.read_page(&selection, Some(&position), 10).await.unwrap()), vec![(B, 1)]);
}

#[tokio::test(start_paused = true)]
async fn a_due_keeper_does_not_stop_a_wait_from_passing_unselected_commits_elsewhere() {
    let pool = Pool::new(&[FIRST, SECOND], &[(A, b"a"), (B, b"b")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let mut position = feed.lookup().await.unwrap();
    pool.commit(&[FIRST], A);
    pool.commit(&[SECOND], B);
    let selection = FeedSelection::Database(A);
    assert_eq!(feed.await_commit(&selection, &mut position, COMMIT_WAIT).await, Ok(CommitWait::Due));
    assert_eq!(position.cursors()[0].since(), 0);
    assert_eq!(position.cursors()[1].since(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_missing_keeper_ends_a_wait_only_on_a_complete_roster() {
    let pool = Pool::new(&[FIRST, SECOND], &[]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let mut position = feed.lookup().await.unwrap();
    pool.keepers.lock().remove(&SECOND);
    *pool.complete.lock() = false;
    assert_eq!(feed.await_commit(&everything(), &mut position, Duration::from_secs(1)).await, Ok(CommitWait::Elapsed));
    pool.keepers.lock().remove(&FIRST);
    assert_eq!(feed.await_commit(&everything(), &mut position, COMMIT_WAIT).await, Err(FeedPollError::KeeperRefused(StorageRefusal::Transient)));
    *pool.complete.lock() = true;
    assert_eq!(feed.await_commit(&everything(), &mut position, COMMIT_WAIT).await, Ok(CommitWait::Due));
}

#[tokio::test(start_paused = true)]
async fn a_wait_ends_at_a_gap_and_at_a_new_keeper() {
    let pool = Pool::new(&[FIRST], &[(A, b"a")]);
    let feed = PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone());
    let start = feed.lookup().await.unwrap();
    pool.with(FIRST, |keeper| (keeper.rows, keeper.trimmed) = (vec![None, None], 2));
    let mut position = start.clone();
    assert_eq!(feed.await_commit(&everything(), &mut position, COMMIT_WAIT).await, Ok(CommitWait::Due));
    assert_eq!(position, start);
    pool.with(FIRST, |keeper| (keeper.rows, keeper.trimmed) = (Vec::new(), 0));
    pool.keepers.lock().insert(SECOND, Keeper { store: 1, trimmed: 0, rows: vec![], refuses: None });
    assert_eq!(feed.await_commit(&everything(), &mut position, COMMIT_WAIT).await, Ok(CommitWait::Due));
}

fn subscription(pool: &Arc<Pool>, config: SubscriptionConfig) -> FeedSubscription {
    FeedSubscription::new(Arc::new(PoolFeed::new(rtdb_effects::system::monotonic(), pool.clone())), everything(), None, config)
}

#[tokio::test(start_paused = true)]
async fn a_subscription_tells_its_start_each_commit_and_where_it_stands_after_a_quiet_wait() {
    let pool = Pool::new(&[FIRST], &[(A, b"a")]);
    let cancel = CancellationToken::new();
    let (pages, mut delivered) = tokio::sync::mpsc::unbounded_channel();
    let run = tokio::spawn(subscription(&pool, SubscriptionConfig::default()).run(cancel.clone(), move |page| {
        let sent = pages.send(page).is_ok();
        async move { sent }
    }));
    let start = delivered.recv().await.unwrap();
    assert!(start.changes.is_empty());
    pool.commit(&[FIRST], A);
    assert_eq!(told(&delivered.recv().await.unwrap()), vec![(A, 1)]);

    pool.with(FIRST, |keeper| keeper.rows.push(None));
    let quiet = delivered.recv().await.unwrap();
    assert!(quiet.changes.is_empty());
    assert_eq!(quiet.position.cursors()[0].point, KeeperPoint::At { store: StoreId(FIRST.0), wal_seq: 2 });
    assert!(tokio::time::timeout(COMMIT_WAIT * 4, delivered.recv()).await.is_err(), "nothing moved since");
    cancel.cancel();
    assert_eq!(run.await.unwrap(), FeedEnd::Cancelled);
}

#[tokio::test]
async fn cancellation_waits_for_a_delivery_before_it_ends_the_subscription() {
    let pool = Pool::new(&[FIRST], &[(A, b"a")]);
    let cancel = CancellationToken::new();
    let release = tokio::sync::Notify::new();
    let gate = &release;
    let run = subscription(&pool, SubscriptionConfig::default()).run(cancel.clone(), |_| async move {
        gate.notified().await;
        true
    });
    tokio::pin!(run);
    assert!(futures::poll!(&mut run).is_pending());
    let reads = pool.reads.load(Ordering::Relaxed);
    cancel.cancel();
    assert!(futures::poll!(&mut run).is_pending());
    release.notify_one();
    assert_eq!(futures::poll!(&mut run), std::task::Poll::Ready(FeedEnd::Cancelled));
    assert_eq!(pool.reads.load(Ordering::Relaxed), reads);
}

#[tokio::test(start_paused = true)]
async fn a_subscription_ends_at_a_definite_refusal_and_after_too_many_others() {
    let storage = StorageRefusal::Gone;
    let config = SubscriptionConfig { max_consecutive_failures: 2, ..SubscriptionConfig::default() };
    for (cause, end) in [
        (StorageRefusal::Unauthorized, FeedEnd::NotInScope),
        (StorageRefusal::Invalid, FeedEnd::MalformedRequest),
        (StorageRefusal::IntegrityFault, FeedEnd::Corrupted),
        (StorageRefusal::Transient, FeedEnd::Unavailable { position: None }),
    ] {
        let pool = Pool::new(&[FIRST], &[(A, b"a")]);
        pool.with(FIRST, |keeper| keeper.refuses = Some(cause));
        let run = subscription(&pool, config).run(CancellationToken::new(), |_| async { panic!("no page was read") });
        assert_eq!(run.await, end);
    }
    assert!(is_definite(&storage));

    let unread = Anomaly::from_code(errors::POOL_FEED_CODEC, "a damaged head");
    let pool = Pool::new(&[FIRST], &[(A, b"a")]);
    let ended = subscription(&pool, config).run(CancellationToken::new(), |_| {
        *pool.unread.lock() = Some(unread.clone());
        pool.commit(&[FIRST], A);
        async { true }
    });
    assert_eq!(ended.await, FeedEnd::Unread(unread.clone()));
}
