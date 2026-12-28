use std::sync::atomic::{AtomicUsize, Ordering};

use logkeeper_proto::Cause;
use rtdb_value::error::Anomaly;
use tokio::sync::Notify;

use super::*;
use crate::logkeeper_logs::tests::Moved;

const A: Uuid = Uuid::from_u128(1);
const B: Uuid = Uuid::from_u128(2);
const FIRST: KeeperId = KeeperId(11);
const SECOND: KeeperId = KeeperId(12);
const STORE: StoreIncarnation = StoreIncarnation(3);

fn ask(since: u64) -> PageAsk { PageAsk { keeper: FIRST, since, max: 128 } }

fn page(from: u64, next: u64) -> CommitPage {
    CommitPage { store: STORE, from_wal_seq: from, next_wal_seq: next, commits: Vec::new() }
}

/// Answers `told` once `release` is notified, and counts its reads.
struct Keeper {
    told: ReadResult<CommitPage>,
    release: Arc<Notify>,
    reads: Arc<AtomicUsize>,
}

impl Keeper {
    fn new(told: ReadResult<CommitPage>) -> Self { Self { told, release: Arc::default(), reads: Arc::default() } }

    fn read(&self) -> impl FnOnce() -> BoxFuture<'static, ReadResult<CommitPage>> + use<> {
        let (told, release, reads) = (self.told.clone(), Arc::clone(&self.release), Arc::clone(&self.reads));
        move || async move {
            reads.fetch_add(1, Ordering::SeqCst);
            release.notified().await;
            told
        }.boxed()
    }

    fn reads(&self) -> usize { self.reads.load(Ordering::SeqCst) }
}

fn later(clock: &Moved, seconds: u64) { clock.seconds.fetch_add(seconds, Ordering::Relaxed); }

#[tokio::test]
async fn readers_with_one_question_share_one_read_of_the_keeper() {
    let (reads, clock, keeper) = (CommitReads::new(), Moved::new(), Keeper::new(Ok(page(4, 9))));
    let asked = futures::future::join_all((0..64).map(|_| reads.page(&clock, ask(4), keeper.read())));
    let (told, ()) = futures::join!(asked, async { keeper.release.notify_one() });
    assert!(told.iter().all(|told| *told == Ok(page(4, 9))));
    assert_eq!(keeper.reads(), 1);
    assert_eq!(reads.pages.in_flight(), 0);

    keeper.release.notify_one();
    reads.page(&clock, ask(4), keeper.read()).await.unwrap();
    assert_eq!(keeper.reads(), 2, "a page with more after it is never told from memory");
}

#[tokio::test]
async fn the_end_of_a_keepers_log_answers_for_it_until_the_next_poll_is_due() {
    let (reads, clock, keeper) = (CommitReads::new(), Moved::new(), Keeper::new(Ok(page(9, 9))));
    for _ in 0..3 {
        keeper.release.notify_one();
        assert_eq!(reads.page(&clock, ask(9), keeper.read()).await, Ok(page(9, 9)));
    }
    assert_eq!(keeper.reads(), 1);

    let behind = Keeper::new(Ok(page(4, 9)));
    behind.release.notify_one();
    assert_eq!(reads.page(&clock, ask(4), behind.read()).await, Ok(page(4, 9)), "an older position asks the keeper");

    later(&clock, 1);
    reads.page(&clock, ask(9), keeper.read()).await.unwrap();
    assert_eq!(keeper.reads(), 2);
}

#[tokio::test]
async fn a_refusal_goes_to_all_who_waited_and_is_not_kept() {
    let (reads, clock, keeper) = (CommitReads::new(), Moved::new(), Keeper::new(Err(Cause::Unreachable)));
    let asked = futures::future::join(reads.page(&clock, ask(0), keeper.read()), reads.page(&clock, ask(0), keeper.read()));
    let (told, ()) = futures::join!(asked, async { keeper.release.notify_one() });
    assert_eq!(told, (Err(Cause::Unreachable), Err(Cause::Unreachable)));
    keeper.release.notify_one();
    assert_eq!(reads.page(&clock, ask(0), keeper.read()).await, Err(Cause::Unreachable));
    assert_eq!(keeper.reads(), 2);
}

#[tokio::test]
async fn a_read_goes_on_while_one_reader_waits_for_it_and_ends_with_the_last() {
    let (reads, clock, keeper) = (CommitReads::new(), Moved::new(), Keeper::new(Ok(page(4, 9))));
    let mut first = Box::pin(reads.page(&clock, ask(4), keeper.read()));
    let mut second = Box::pin(reads.page(&clock, ask(4), keeper.read()));
    assert!(futures::poll!(first.as_mut()).is_pending() && futures::poll!(second.as_mut()).is_pending());
    drop(first);
    assert_eq!(reads.pages.in_flight(), 1);
    drop(second);
    assert_eq!(reads.pages.in_flight(), 0);

    keeper.release.notify_one();
    assert_eq!(reads.page(&clock, ask(4), keeper.read()).await, Ok(page(4, 9)));
    assert_eq!(keeper.reads(), 2, "a read that was dropped is never joined");
}

#[tokio::test]
async fn readers_of_one_commit_share_the_head_read_and_a_read_without_a_commit_is_its_own() {
    let (reads, started, release) = (CommitReads::new(), Arc::new(AtomicUsize::new(0)), Arc::new(Notify::new()));
    let read = || {
        let (started, release) = (Arc::clone(&started), Arc::clone(&release));
        move || async move {
            started.fetch_add(1, Ordering::SeqCst);
            release.notified().await;
            Ok(None)
        }.boxed()
    };
    let commit = Some((SegmentId(9), Lsn(3)));
    let asked = futures::future::join_all((0..16).map(|_| reads.head(A, commit, read())));
    let (told, ()) = futures::join!(asked, async { release.notify_one() });
    assert!(told.iter().all(|told| *told == Ok(None)));
    assert_eq!(started.load(Ordering::SeqCst), 1);

    let mut unclaimed: Vec<_> = (0..2).map(|_| Box::pin(reads.head(A, None, read()))).collect();
    for asked in &mut unclaimed {
        assert!(futures::poll!(asked.as_mut()).is_pending());
    }
    assert_eq!(started.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn a_shared_read_dropped_at_any_await_leaves_the_flights() {
    let awaits = rtdb_effects::cancel::at_every_await(
        async || Flights::<u8, u8>::new(),
        async |flights| {
            let read = flights.join(1, || async {
                tokio::task::yield_now().await;
                tokio::task::yield_now().await;
                7
            }.boxed());
            read.await
        },
        async |flights, _| {
            assert_eq!(flights.in_flight(), 0);
            assert_eq!(flights.join(1, || async { 8 }.boxed()).await, 8, "the next caller starts a read of its own");
        },
    ).await;
    assert_eq!(awaits, 2);
}

/// The members of each database's open segment. An unreadable head has an error.
#[derive(Default)]
struct Heads {
    members: Mutex<BTreeMap<Uuid, Result<Option<Vec<KeeperId>>>>>,
    unlisted: Mutex<Option<Anomaly>>,
    /// How many databases one part holds at most.
    page: usize,
    parts: AtomicUsize,
}

impl Heads {
    fn new(page: usize, members: &[(Uuid, &[KeeperId])]) -> Self {
        let members = members.iter().map(|(db, keepers)| (*db, Ok(Some(keepers.to_vec())))).collect();
        Self { members: Mutex::new(members), page, ..Self::default() }
    }

    fn set(&self, db: Uuid, members: Result<Option<Vec<KeeperId>>>) { self.members.lock().insert(db, members); }

    fn parts(&self) -> usize { self.parts.load(Ordering::SeqCst) }
}

#[async_trait::async_trait]
impl PoolHeads for Heads {
    async fn part(&self, after: Option<Uuid>, limit: usize) -> Result<DatabasePage> {
        self.parts.fetch_add(1, Ordering::SeqCst);
        if let Some(error) = self.unlisted.lock().clone() {
            return Err(error);
        }
        let mut databases: Vec<Uuid> =
            self.members.lock().keys().copied().filter(|db| after.is_none_or(|after| after < *db)).collect();
        let more = databases.len() > self.page.min(limit);
        databases.truncate(self.page.min(limit));
        Ok(DatabasePage { databases, more })
    }

    async fn members(&self, db: Uuid) -> Result<Option<Vec<KeeperId>>> {
        self.members.lock().get(&db).cloned().unwrap_or(Ok(None))
    }
}

fn unread() -> Anomaly { Anomaly::from_code(rtdb_cell_registers::errors::LOG_TIER, "no answer") }

fn told(keepers: &[KeeperId], complete: bool) -> KeeperRoster { KeeperRoster { keepers: keepers.to_vec(), complete } }

#[test]
fn feed_keys_clear_at_capacity() {
    assert!(!clear_feed_keys(FEED_KEYS - 1, FEED_KEYS));
    assert!(clear_feed_keys(FEED_KEYS, FEED_KEYS));
    assert!(clear_feed_keys(FEED_KEYS + 1, FEED_KEYS));
}

#[test]
fn forgetting_one_database_keeps_a_shared_keeper_until_the_last_seat_leaves() {
    let mut known = Known::default();
    known.learn(A, Some(vec![FIRST, SECOND]));
    known.learn(B, Some(vec![FIRST]));
    known.pass += 1;
    known.keep(B);
    known.end(false);
    assert_eq!(known.roster(), told(&[FIRST], false));
    assert_eq!(known.seats.get(&FIRST), Some(&1));
    known.learn(B, None);
    assert_eq!(known.roster(), told(&[], false));
}

#[tokio::test]
async fn the_roster_is_complete_only_once_every_head_was_read() {
    let (roster, clock) = (Roster::new(), Moved::new());
    let heads = Heads::new(1, &[(A, &[FIRST]), (B, &[FIRST, SECOND])]);
    assert_eq!(roster.keepers(&heads, &clock).await.unwrap(), told(&[FIRST], false));
    assert_eq!(roster.keepers(&heads, &clock).await.unwrap(), told(&[FIRST, SECOND], true));
    assert_eq!(roster.keepers(&heads, &clock).await.unwrap(), told(&[FIRST, SECOND], true));
    assert_eq!(heads.parts(), 2, "the next pass waits for its period");
}

#[tokio::test]
async fn the_roster_refreshes_at_its_deadline_and_never_one_nanosecond_early() {
    let (roster, clock) = (Roster::new(), Moved::new());
    let heads = Heads::new(1, &[(A, &[FIRST])]);
    assert_eq!(roster.keepers(&heads, &clock).await.unwrap(), told(&[FIRST], true));
    heads.set(A, Ok(Some(vec![SECOND])));
    roster.pass.lock().await.due = Some(clock.now() + Duration::from_nanos(1));
    assert_eq!(roster.keepers(&heads, &clock).await.unwrap(), told(&[FIRST], true));
    assert_eq!(heads.parts(), 1);
    roster.pass.lock().await.due = Some(clock.now());
    assert_eq!(roster.keepers(&heads, &clock).await.unwrap(), told(&[SECOND], true));
    assert_eq!(heads.parts(), 2);
}

#[tokio::test]
async fn a_keeper_leaves_the_roster_with_its_last_open_segment() {
    let (roster, clock) = (Roster::new(), Moved::new());
    let heads = Heads::new(8, &[(A, &[FIRST]), (B, &[SECOND])]);
    roster.keepers(&heads, &clock).await.unwrap();
    heads.set(A, Ok(None));
    heads.members.lock().remove(&B);
    later(&clock, HEAD_READ_PERIOD.as_secs());
    assert_eq!(roster.keepers(&heads, &clock).await.unwrap(), told(&[], true), "one is sealed and the other left the pool");
}

#[tokio::test]
async fn an_unreadable_head_keeps_its_keepers_and_the_roster_incomplete() {
    let (roster, clock) = (Roster::new(), Moved::new());
    let heads = Heads::new(8, &[(A, &[FIRST]), (B, &[SECOND])]);
    roster.keepers(&heads, &clock).await.unwrap();
    heads.set(A, Err(unread()));
    later(&clock, HEAD_READ_PERIOD.as_secs());
    assert_eq!(roster.keepers(&heads, &clock).await.unwrap(), told(&[FIRST, SECOND], false));

    *heads.unlisted.lock() = Some(unread());
    later(&clock, HEAD_READ_PERIOD.as_secs());
    assert_eq!(roster.keepers(&heads, &clock).await.unwrap(), told(&[FIRST, SECOND], false), "what is known still answers");
}

#[tokio::test]
async fn a_pool_that_was_never_listed_has_no_roster() {
    let (roster, clock) = (Roster::new(), Moved::new());
    let heads = Heads::new(8, &[(A, &[FIRST])]);
    *heads.unlisted.lock() = Some(unread());
    assert_eq!(roster.keepers(&heads, &clock).await, Err(unread()));
    *heads.unlisted.lock() = None;
    assert_eq!(roster.keepers(&heads, &clock).await.unwrap(), told(&[FIRST], true));
}

#[tokio::test]
async fn a_failed_second_page_propagates_until_the_first_pass_ends_then_retries_at_the_same_cursor() {
    let (roster, clock) = (Roster::new(), Moved::new());
    let heads = Heads::new(1, &[(A, &[FIRST]), (B, &[SECOND])]);
    assert_eq!(roster.keepers(&heads, &clock).await.unwrap(), told(&[FIRST], false));
    *heads.unlisted.lock() = Some(unread());
    assert_eq!(roster.keepers(&heads, &clock).await, Err(unread()));
    *heads.unlisted.lock() = None;
    assert_eq!(roster.keepers(&heads, &clock).await.unwrap(), told(&[FIRST, SECOND], true));

    later(&clock, HEAD_READ_PERIOD.as_secs());
    roster.keepers(&heads, &clock).await.unwrap();
    heads.set(B, Ok(None));
    *heads.unlisted.lock() = Some(unread());
    later(&clock, HEAD_READ_PERIOD.as_secs());
    assert_eq!(roster.keepers(&heads, &clock).await.unwrap(), told(&[FIRST, SECOND], true));
    *heads.unlisted.lock() = None;
    assert_eq!(roster.keepers(&heads, &clock).await.unwrap(), told(&[FIRST, SECOND], true));
    assert_eq!(heads.parts(), 5);
    later(&clock, HEAD_READ_PERIOD.as_secs());
    assert_eq!(roster.keepers(&heads, &clock).await.unwrap(), told(&[FIRST], true));
    assert_eq!(heads.parts(), 6);
}

#[tokio::test]
async fn a_head_that_a_subscriber_reads_changes_the_roster_at_once() {
    let (reads, clock) = (CommitReads::new(), Moved::new());
    let heads = Heads::new(8, &[(A, &[FIRST])]);
    reads.roster.keepers(&heads, &clock).await.unwrap();
    reads.roster.known.lock().learn(B, Some(vec![SECOND]));
    assert_eq!(reads.roster.keepers(&heads, &clock).await.unwrap(), told(&[FIRST, SECOND], true));
    reads.head(B, None, || async { Ok(None) }.boxed()).await.unwrap();
    assert_eq!(reads.roster.keepers(&heads, &clock).await.unwrap(), told(&[FIRST], true));
}
