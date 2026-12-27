use std::sync::atomic::{AtomicUsize, Ordering};

use {rtdb_log::physical::{CommittedSeal, DurablePoint, Head, SealedCut}, rtdb_log::physical::{EMPTY_CHAIN, LogId, StoreIncarnation}};
use parking_lot::Mutex;
use rtdb_domain::placement::{PoolId, Scope};
use tokio_util::sync::CancellationToken;

use crate::{COMMIT_WAIT, FeedChangeKind, FeedEnd, FeedSubscription, SubscriptionConfig};

use super::*;

const A: Uuid = Uuid::from_u128(1);
const B: Uuid = Uuid::from_u128(2);
const C: Uuid = Uuid::from_u128(3);
const FIRST: KeeperId = KeeperId(11);
const SECOND: KeeperId = KeeperId(12);

/// One keeper's write-ahead log of the pool: rows with or without a commit, numbered from 1.
struct Keeper {
    store: u128,
    /// The rows up to this one are gone.
    trimmed: u64,
    rows: Vec<Option<(Uuid, u64)>>,
    refuses: Option<Cause>,
}

impl Keeper {
    fn page(&self, since: u64, max: u32) -> ReadResult<CommitPage> {
        if let Some(cause) = &self.refuses {
            return Err(cause.clone());
        }
        let end = self.rows.len() as u64;
        let from = if since < self.trimmed || since > end { self.trimmed } else { since };
        let mut page = CommitPage { store: StoreIncarnation(self.store), from_wal_seq: from, next_wal_seq: from, commits: Vec::new() };
        for (at, row) in (1..).zip(&self.rows).filter(|(at, _)| *at > from) {
            if let Some((db, end)) = row {
                if page.commits.len() == max as usize {
                    break;
                }
                page.commits.push(CommittedSeal {
                    log: LogId(db.as_u128()), segment: segment(), end_lsn: Lsn(*end), seal_digest: [0; 32],
                });
            }
            page.next_wal_seq = at;
        }
        Ok(page)
    }
}

fn segment() -> SegmentId { SegmentId(7) }

struct Pool {
    keepers: Mutex<BTreeMap<KeeperId, Keeper>>,
    complete: Mutex<bool>,
    /// The feed key and the head version of each database.
    heads: Mutex<BTreeMap<Uuid, (&'static [u8], u64)>>,
    unread: Mutex<Option<Anomaly>>,
    observed: Mutex<Vec<(Uuid, Option<(SegmentId, Lsn)>)>>,
    reads: AtomicUsize,
}

impl Pool {
    fn new(keepers: &[KeeperId], heads: &[(Uuid, &'static [u8])]) -> Arc<Self> {
        Arc::new(Self {
            keepers: Mutex::new(keepers.iter().map(|keeper| {
                (*keeper, Keeper { store: keeper.0, trimmed: 0, rows: Vec::new(), refuses: None })
            }).collect()),
            complete: Mutex::new(true),
            heads: Mutex::new(heads.iter().map(|(db, key)| (*db, (*key, 0))).collect()),
            unread: Mutex::new(None),
            observed: Mutex::new(Vec::new()),
            reads: AtomicUsize::new(0),
        })
    }

    /// Commits in `db`, on each of `keepers`.
    fn commit(&self, keepers: &[KeeperId], db: Uuid) {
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

    fn with(&self, keeper: KeeperId, change: impl FnOnce(&mut Keeper)) {
        change(self.keepers.lock().get_mut(&keeper).unwrap());
    }

    fn observed(&self) -> Vec<Uuid> { std::mem::take(&mut *self.observed.lock()).into_iter().map(|(db, _)| db).collect() }
}

#[async_trait]
impl CommitSource for Pool {
    async fn keepers(&self) -> Result<KeeperRoster> {
        Ok(KeeperRoster { keepers: self.keepers.lock().keys().copied().collect(), complete: *self.complete.lock() })
    }

    async fn read_commits(&self, keeper: KeeperId, since: u64, max: u32) -> ReadResult<CommitPage> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.keepers.lock().get(&keeper).ok_or(Cause::Unreachable)?.page(since, max)
    }

    async fn feed_key(&self, db: Uuid) -> Result<Option<Bytes>> {
        Ok(self.heads.lock().get(&db).map(|(key, _)| Bytes::from_static(key)))
    }

    async fn databases(&self, after: Option<Uuid>, limit: usize) -> Result<DatabasePage> {
        let mut rest: Vec<Uuid> = self.heads.lock().keys().copied().filter(|db| after.is_none_or(|after| after < *db)).collect();
        let more = rest.len() > limit;
        rest.truncate(limit);
        Ok(DatabasePage { databases: rest, more })
    }

    async fn observe(&self, db: Uuid, feed_key: Bytes, claim: Option<(SegmentId, Lsn)>) -> Result<Option<FeedChange>> {
        if let Some(error) = self.unread.lock().clone() {
            return Err(error);
        }
        self.observed.lock().push((db, claim));
        let Some((_, version)) = self.heads.lock().get(&db).copied() else { return Ok(None) };
        Ok(Some(FeedChange {
            db: Scope {
                cell: "cell".to_owned().try_into().unwrap(),
                pool: PoolId::new("domain".to_owned().try_into().unwrap(), "pool".to_owned().try_into().unwrap()),
            }.db(db),
            feed_key,
            head_version: version,
            head: Head::Sealed {
                cut: SealedCut { through: Lsn(version), chain: EMPTY_CHAIN, opaque_root_digest: [1; 32] },
                proof: DurablePoint::Empty,
            },
            source_id: 0,
            source_seq: 0,
            kind: FeedChangeKind::Cold { through: version },
            seal: None,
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
    pool.with(FIRST, |keeper| keeper.refuses = Some(Cause::Corrupted));
    pool.commit(&[SECOND], A);
    let page = feed.read_page(&everything(), Some(&start), 10).await.unwrap();
    assert_eq!((told(&page), page.end), (vec![(A, 1)], FeedPageEnd::CaughtUp));
    pool.with(SECOND, |keeper| keeper.refuses = Some(Cause::Unreachable));
    assert_eq!(
        feed.read_page(&everything(), Some(&start), 10).await,
        Err(FeedPollError::KeeperRefused(Cause::Unreachable)), "that keeper may answer later",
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
    let past = KeeperPoint::At { store: StoreIncarnation(FIRST.0), wal_seq: 1 };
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
    assert_eq!(feed.await_commit(&everything(), &mut position, COMMIT_WAIT).await, Err(FeedPollError::KeeperRefused(Cause::Unreachable)));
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
    assert_eq!(quiet.position.cursors()[0].point, KeeperPoint::At { store: StoreIncarnation(FIRST.0), wal_seq: 2 });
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
    let storage = Cause::StorageDenied { access: rtdb_log::physical::StorageAccess::Read, object: "chunk".to_owned() };
    let config = SubscriptionConfig { max_consecutive_failures: 2, ..SubscriptionConfig::default() };
    for (cause, end) in [
        (Cause::NotInScope, FeedEnd::NotInScope),
        (Cause::Malformed, FeedEnd::MalformedRequest),
        (Cause::Corrupted, FeedEnd::Corrupted),
        (Cause::Unreachable, FeedEnd::Unavailable { position: None }),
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
