use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use logkeeper_contract::{CellId, FeedKey, KeeperId, OwnerRoute, Scope};
use tokio::sync::Notify;

use super::*;

fn stream() -> AdvanceStream {
    AdvanceStream {
        scope: Scope { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("pool") },
        range: FeedKeyRange { start: FeedKey::new(vec![0]).unwrap(), end: None },
        birth: 1,
    }
}

fn cursor() -> OwnerCursor {
    OwnerCursor { stream: stream(), owner: KeeperId(7), generation: 1, seq: 4 }
}

fn routing(view: u64, owners: &[u128]) -> AdvanceRouting {
    AdvanceRouting {
        view,
        routes: vec![OwnerRoute { stream: stream(), owners: owners.iter().copied().map(KeeperId).collect(), active: true }],
    }
}

/// Keeper tails answering from scripts: each routes call takes the next routing (the last repeats), and each hold
/// takes the next answer once `release` is notified, or at once when no release is asked.
struct ScriptedTails {
    routings: Mutex<Vec<AdvanceRouting>>,
    holds: Mutex<Vec<ReadResult<HeldAdvance>>>,
    held_views: Mutex<Vec<u64>>,
    release: Option<Arc<Notify>>,
    dropped: Arc<AtomicBool>,
    routed: AtomicUsize,
}

impl ScriptedTails {
    fn new(routings: Vec<AdvanceRouting>, holds: Vec<ReadResult<HeldAdvance>>, release: Option<Arc<Notify>>) -> Arc<Self> {
        Arc::new(Self {
            routings: Mutex::new(routings), holds: Mutex::new(holds), held_views: Mutex::new(Vec::new()), release,
            dropped: Arc::new(AtomicBool::new(false)), routed: AtomicUsize::new(0),
        })
    }

    fn held_views(&self) -> Vec<u64> {
        self.held_views.lock().clone()
    }
}

/// Marks its hold dropped before it answered: the held read was cancelled.
struct Cancelled(Arc<AtomicBool>, bool);

impl Drop for Cancelled {
    fn drop(&mut self) {
        if !self.1 {
            self.0.store(true, Ordering::SeqCst);
        }
    }
}

impl OwnerTails for ScriptedTails {
    fn routes<'a>(&'a self, _: &'a FeedKeyRange, _: &'a AdvanceStream) -> BoxFuture<'a, ReadResult<AdvanceRouting>> {
        self.routed.fetch_add(1, Ordering::SeqCst);
        let mut routings = self.routings.lock();
        let next = if routings.len() > 1 { routings.remove(0) } else { routings[0].clone() };
        Box::pin(async move { Ok(next) })
    }

    fn hold<'a>(&'a self, view: u64, _: &'a OwnerCursor, bound: Duration) -> BoxFuture<'a, ReadResult<HeldAdvance>> {
        assert_eq!(bound, HOLD, "one shared read is one keeper hold");
        self.held_views.lock().push(view);
        let answer = self.holds.lock().remove(0);
        let release = self.release.clone();
        let dropped = Arc::clone(&self.dropped);
        Box::pin(async move {
            let mut guard = Cancelled(dropped, false);
            if let Some(release) = release {
                release.notified().await;
            }
            guard.1 = true;
            answer
        })
    }
}

#[tokio::test]
async fn many_subscribers_at_one_cursor_share_one_held_read_and_are_all_woken_by_its_answer() {
    let release = Arc::new(Notify::new());
    let tail = OwnerCursor { seq: 5, ..cursor() };
    let tails = ScriptedTails::new(vec![routing(3, &[7])], vec![Ok(HeldAdvance::Advanced { tail })], Some(Arc::clone(&release)));
    let reads = AdvanceReads::new();
    let subscribers: Vec<_> = (0..64)
        .map(|_| reads.wait(Arc::clone(&tails), stream().range, cursor()))
        .collect();
    assert_eq!(reads.waits.in_flight(), 1);
    let woken = tokio::spawn(futures::future::join_all(subscribers));
    tokio::task::yield_now().await;
    release.notify_one();
    let answers = woken.await.unwrap();
    assert_eq!(answers.len(), 64);
    assert!(answers.iter().all(|answer| *answer == Ok(AdvanceWait::Advanced)));
    assert_eq!(tails.held_views(), vec![3], "one held read for every subscriber");
    assert_eq!(tails.routed.load(Ordering::SeqCst), 1, "one route lookup for every subscriber");
    assert_eq!(reads.waits.in_flight(), 0, "an answered read leaves the node's flights");
}

#[tokio::test]
async fn subscribers_at_different_cursors_hold_separate_reads() {
    let tails = ScriptedTails::new(vec![routing(3, &[7])], vec![Ok(HeldAdvance::Elapsed), Ok(HeldAdvance::Elapsed)], None);
    let reads = AdvanceReads::new();
    let first = reads.wait(Arc::clone(&tails), stream().range, cursor());
    let second = reads.wait(Arc::clone(&tails), stream().range, OwnerCursor { seq: 9, ..cursor() });
    assert_eq!(reads.waits.in_flight(), 2);
    assert_eq!(futures::join!(first, second), (Ok(AdvanceWait::Elapsed), Ok(AdvanceWait::Elapsed)));
    assert_eq!(tails.held_views().len(), 2);
}

#[tokio::test]
async fn a_busy_owner_is_routed_again_and_held_again_under_the_new_view_at_once() {
    let tail = OwnerCursor { seq: 5, ..cursor() };
    let tails = ScriptedTails::new(
        vec![routing(3, &[7, 8]), routing(4, &[7, 8])],
        vec![Err(Refusal::Busy), Ok(HeldAdvance::Advanced { tail })],
        None,
    );
    let answer = held_wait(Arc::clone(&tails), stream().range, cursor()).await;
    assert_eq!(answer, Ok(AdvanceWait::Advanced));
    assert_eq!(tails.held_views(), vec![3, 4], "the busy read is held again under the view the routes now name");
}

#[tokio::test]
async fn a_busy_owner_that_moved_out_of_the_stream_hands_the_subscriber_to_its_next_read() {
    let tails = ScriptedTails::new(vec![routing(3, &[7]), routing(4, &[8])], vec![Err(Refusal::Busy)], None);
    assert_eq!(held_wait(Arc::clone(&tails), stream().range, cursor()).await, Ok(AdvanceWait::Advanced));
    assert_eq!(tails.held_views(), vec![3], "nothing is held at an owner the stream no longer has");
}

#[tokio::test]
async fn a_busy_owner_on_unchanged_routes_is_its_cap_and_goes_to_the_subscribers_backoff() {
    let tails = ScriptedTails::new(vec![routing(3, &[7])], vec![Err(Refusal::Busy)], None);
    assert_eq!(held_wait(Arc::clone(&tails), stream().range, cursor()).await, Err(ReadRangeError::KeeperRefused(Refusal::Busy)));
    assert_eq!(tails.held_views(), vec![3], "the capped owner is not asked again by this read");
    assert_eq!(tails.routed.load(Ordering::SeqCst), 2, "the routes were looked up again before refusing");
}

#[tokio::test]
async fn a_denied_scope_ends_the_held_tail_without_rerouting() {
    let tails = ScriptedTails::new(vec![routing(3, &[7])], vec![Err(Refusal::NotInScope)], None);
    assert_eq!(
        held_wait(Arc::clone(&tails), stream().range, cursor()).await,
        Err(ReadRangeError::KeeperRefused(Refusal::NotInScope)),
    );
    assert_eq!(tails.held_views(), vec![3]);
    assert_eq!(tails.routed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_stream_that_left_the_view_is_read_again_without_a_hold() {
    let tails = ScriptedTails::new(vec![AdvanceRouting { view: 3, routes: Vec::new() }], Vec::new(), None);
    assert_eq!(held_wait(Arc::clone(&tails), stream().range, cursor()).await, Ok(AdvanceWait::Advanced));
    assert!(tails.held_views().is_empty());
}

#[tokio::test]
async fn dropping_every_subscriber_cancels_the_held_read_and_the_next_wait_holds_afresh() {
    let release = Arc::new(Notify::new());
    let tail = OwnerCursor { seq: 5, ..cursor() };
    let tails = ScriptedTails::new(
        vec![routing(3, &[7])],
        vec![Ok(HeldAdvance::Elapsed), Ok(HeldAdvance::Advanced { tail })],
        Some(Arc::clone(&release)),
    );
    let reads = AdvanceReads::new();
    let first = reads.wait(Arc::clone(&tails), stream().range, cursor());
    let second = reads.wait(Arc::clone(&tails), stream().range, cursor());
    assert!(tokio::time::timeout(Duration::from_millis(20), first).await.is_err(), "the first subscriber gives up");
    assert!(!tails.dropped.load(Ordering::SeqCst), "another subscriber still waits on the read");
    assert_eq!(reads.waits.in_flight(), 1);
    drop(second);
    assert!(tails.dropped.load(Ordering::SeqCst), "the last subscriber's drop cancels the held read");
    assert_eq!(reads.waits.in_flight(), 0);

    let again = tokio::spawn(reads.wait(Arc::clone(&tails), stream().range, cursor()));
    tokio::task::yield_now().await;
    release.notify_one();
    assert_eq!(again.await.unwrap(), Ok(AdvanceWait::Advanced));
    assert_eq!(tails.held_views(), vec![3, 3], "a cancelled read is never joined");
}

#[tokio::test]
async fn subscribers_reading_one_advance_share_one_head_read() {
    let reads = AdvanceReads::new();
    let started = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(Notify::new());
    let db = DbRef { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("pool"), db: logkeeper_contract::DbId(1) };
    let advance = (db, SegmentId(9), Lsn(3));
    let joined: Vec<_> = (0..16)
        .map(|_| {
            let (started, release) = (Arc::clone(&started), Arc::clone(&release));
            reads.head(advance.clone(), move || {
                started.fetch_add(1, Ordering::SeqCst);
                async move {
                    release.notified().await;
                    Err(Refusal::NotFound)
                }
                .boxed()
            })
        })
        .collect();
    let read = tokio::spawn(futures::future::join_all(joined));
    tokio::task::yield_now().await;
    release.notify_one();
    let answers = read.await.unwrap();
    assert!(answers.iter().all(|answer| matches!(answer, Err(Refusal::NotFound))));
    assert_eq!(started.load(Ordering::SeqCst), 1, "one head-register read per advance on the node");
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
