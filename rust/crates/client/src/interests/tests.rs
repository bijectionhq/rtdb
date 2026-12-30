use std::collections::{BTreeSet, VecDeque};

use async_trait::async_trait;
use bijection_effects::{Entropy, EntropyFailed};
use futures::{FutureExt, StreamExt, channel::mpsc, join, poll};
use rtdb_client_api::{
    COMMANDS_IN_FLIGHT, ChangeEvent, ChangePage, Database, Decision, Feed, Follow, InterestEvent, InterestPage, 
    ReadPage, ReadRequest, Rebuild, Schema, SchemaError, SchemaStatus, SubmitError,
};
use rtdb_client_api::RaisedFloor;
use rtdb_changes::{changes::{ChangeGroup, LastRestore}, interest::ChangeProjection};
use rtdb_submit::submit::Submit;
use rtdb_schema::model::TableName;
use rtdb_storage_encoding::coord::{Cut, DatabaseId};
use rtdb_value::{error::{Kind, UnavailableKind}, timestamp::Timestamp};

use super::*;
use crate::test_clock::TestClock;

const ID: DatabaseId = DatabaseId([7; 16]);

struct NoDraw;
impl Entropy for NoDraw {
    fn fill_bytes(&self, _: &mut [u8]) -> Result<(), EntropyFailed> { Err(EntropyFailed) }
}

/// A database that answers `changes` from a list, and says what it was asked.
#[derive(Default)]
struct Listed {
    heads: Mutex<VecDeque<u64>>,
    rows: Mutex<VecDeque<(rtdb_client_api::ReadAt, ReadPage)>>,
    streams: Arc<Streams>,
    feeds: Mutex<VecDeque<Feed>>,
    asked: Mutex<Vec<u64>>,
}

#[async_trait]
impl Database for Listed {
    fn id(&self) -> DatabaseId { ID }
    async fn submit(&self, _: &Submit) -> Result<Decision, SubmitError> { panic!("not asked") }
    async fn read(&self, request: &ReadRequest) -> Result<ReadPage, Anomaly> {
        if !request.asks.is_empty() {
            let (at, page) = self.rows.lock().pop_front().unwrap();
            assert_eq!(request.at, at);
            return Ok(page);
        }
        Ok(ReadPage { cut: cut(self.heads.lock().pop_front().unwrap()), answers: vec![], versions: None, verified: None })
    }
    async fn read_view(&self, _: &rtdb_client_api::ViewRequest) -> Result<rtdb_client_api::ViewPage, Anomaly> {
        Ok(rtdb_client_api::ViewPage {
            cut: cut(self.heads.lock().pop_front().unwrap()), content: rtdb_client_api::ViewContent::Top(vec![]),
            versions: None, verified: None,
        })
    }
    async fn changes(&self, follow: &Follow) -> Result<Feed, Anomaly> {
        self.asked.lock().push(follow.after.0);
        let next = self.feeds.lock().pop_front();
        match next {
            Some(feed) => Ok(feed),
            None => std::future::pending().await,
        }
    }
    fn history_pins(self: std::sync::Arc<Self>) -> Result<std::sync::Arc<dyn rtdb_client_api::PinStore>, Anomaly> { panic!("not asked") }
    async fn retained_floor(&self) -> Result<Version, Anomaly> { panic!("not asked") }
    async fn raise_floor(&self, _: Version) -> Result<RaisedFloor<rtdb_client_api::Cut>, Anomaly> { panic!("not asked") }
    async fn witnessed_time(&self) -> Result<Timestamp, Anomaly> { panic!("not asked") }
    async fn apply_schema(&self, _: &Schema) -> Result<SchemaStatus, SchemaError> { panic!("not asked") }
}

#[derive(Clone, Debug, PartialEq)]
enum Asked { Open(u64), Register(u64), Unregister(u64) }

/// Streams whose notices the test sends.
#[derive(Default)]
struct Streams { asked: Arc<Mutex<Vec<Asked>>>, notices: Mutex<Option<mpsc::UnboundedSender<Notice>>> }

struct Stream { asked: Arc<Mutex<Vec<Asked>>>, notices: mpsc::UnboundedReceiver<Notice> }

impl InterestSource for Listed {
    fn open(self: Arc<Self>, after: Version) -> Box<dyn InterestStream> {
        self.streams.asked.lock().push(Asked::Open(after.0));
        let (sender, notices) = mpsc::unbounded();
        *self.streams.notices.lock() = Some(sender);
        Box::new(Stream { asked: Arc::clone(&self.streams.asked), notices })
    }
    fn learn(&self, _: &Anomaly) {}
}

#[async_trait]
impl InterestStream for Stream {
    fn register(&mut self, id: u64, _: &Selection) { self.asked.lock().push(Asked::Register(id)); }
    fn unregister(&mut self, id: u64) { self.asked.lock().push(Asked::Unregister(id)); }
    async fn next(&mut self) -> Notice { self.notices.next().await.expect("the test holds the sender") }
}

struct Setup { hub: InterestHub, database: Arc<Listed>, streams: Arc<Streams> }

impl Setup {
    fn new() -> Self {
        let database = Arc::new(Listed::default());
        let streams = database.streams.clone();
        let effects = Effects { clock: Arc::new(TestClock), entropy: Arc::new(NoDraw) };
        Self { hub: InterestHub::new(database.clone(), effects), database, streams }
    }

    fn say(&self, notice: Notice) { self.streams.notices.lock().as_ref().expect("a stream is open").unbounded_send(notice).unwrap(); }

    fn asked(&self) -> Vec<Asked> { std::mem::take(&mut *self.streams.asked.lock()) }

    fn registered(&self) -> Vec<u64> {
        self.asked().into_iter().filter_map(|asked| if let Asked::Register(id) = asked { Some(id) } else { None }).collect()
    }
}

fn selection(table: &str) -> Selection {
    Selection {
        table: TableName::new("app", table).unwrap(), partition_in: Default::default(), partition_prefixes: Default::default(), filter: None,
        projection: ChangeProjection::Full,
    }
}

fn cut(at: u64) -> rtdb_client_api::Cut { rtdb_client_api::Cut { basis: Cut::new(ID.0, at), timestamp: Timestamp(1) } }

fn event() -> ChangeEvent { ChangeEvent::Unnamed { table: TableName::new("app", "notes").unwrap() } }

/// A page with one commit at its end for each of the interests.
fn page(through: u64, interests: &[u64]) -> Notice {
    let events: Vec<_> = interests.iter().map(|&interest| InterestEvent { interest, event: event() }).collect();
    let commits = if events.is_empty() { Vec::new() } else { vec![ChangeGroup { at: Version(through), events }] };
    Notice::Page(InterestPage { through: cut(through), commits })
}

fn registered(id: u64, after: u64) -> Notice { Notice::Registered { id, after: Version(after) } }

fn commits(told: Result<Followed, Anomaly>) -> Vec<u64> {
    match told {
        Ok(Followed::Page(page)) => page.commits.iter().map(|commit| commit.at.0).collect(),
        other => panic!("{other:?}"),
    }
}

fn direct(after: u64, through: u64) -> Feed {
    Feed::Page(ChangePage { after: Version(after), through: cut(through), commits: vec![ChangeGroup { at: Version(through), events: vec![event()] }] })
}

fn outage() -> Anomaly { Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), "gone") }

#[tokio::test(start_paused = true)]
async fn equal_selections_are_registered_once_and_both_followers_hear() {
    let setup = Setup::new();
    let (mut one, mut two) = (setup.hub.follow(selection("notes"), Version(3)), setup.hub.follow(selection("notes"), Version(3)));
    let id = {
        let (mut first, mut second) = (Box::pin(one.next()), Box::pin(two.next()));
        assert!(poll!(&mut first).is_pending() && poll!(&mut second).is_pending());
        let asked = setup.asked();
        let [Asked::Open(3), Asked::Register(id)] = asked[..] else { panic!("{asked:?}") };
        setup.say(registered(id, 3));
        setup.say(page(5, &[id]));
        let (first, second) = join!(first, second);
        assert_eq!((commits(first), commits(second)), (vec![5], vec![5]));
        id
    };
    assert_eq!((one.covered_through(), two.covered_through()), (Version(5), Version(5)));
    let mut driving = Box::pin(one.next());
    let mut waiting = Box::pin(two.next());
    assert!(poll!(&mut driving).is_pending() && poll!(&mut waiting).is_pending());
    setup.say(page(6, &[id]));
    drop(driving);
    assert_eq!(commits(waiting.now_or_never().expect("the waiter takes the stream")), [6]);
    assert_eq!(commits(one.next().now_or_never().expect("the cancelled reader keeps its page")), [6]);
    assert!(one.next().now_or_never().is_none() && two.next().now_or_never().is_none());
    assert!(setup.asked().is_empty());
    assert!(setup.database.asked.lock().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_follower_behind_the_stream_reads_the_gap_from_the_history_and_then_joins() {
    let setup = Setup::new();
    let mut ahead = setup.hub.follow(selection("notes"), Version(9));
    assert!(ahead.next().now_or_never().is_none());
    let id = setup.registered()[0];
    setup.say(registered(id, 9));
    assert!(ahead.next().now_or_never().is_none());
    let mut behind = setup.hub.follow(selection("notes"), Version(4));
    setup.database.feeds.lock().push_back(direct(4, 9));
    assert_eq!(commits(behind.next().await), [9]);
    assert_eq!(*setup.database.asked.lock(), [4]);
    setup.say(page(12, &[id]));
    assert_eq!(commits(behind.next().await), [12]);
    assert_eq!(commits(ahead.next().await), [12]);
    assert_eq!(*setup.database.asked.lock(), [4]);
}

#[tokio::test(start_paused = true)]
async fn a_broken_stream_goes_on_where_it_stood() {
    let setup = Setup::new();
    let mut follower = setup.hub.follow(selection("notes"), Version(3));
    assert!(follower.next().now_or_never().is_none());
    let id = setup.registered()[0];
    setup.say(registered(id, 3));
    setup.say(page(8, &[]));
    setup.say(Notice::Broken(outage()));
    {
        let mut next = Box::pin(follower.next());
        assert!(poll!(&mut next).is_pending());
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(poll!(&mut next).is_pending());
        assert_eq!(setup.asked(), [Asked::Open(8), Asked::Register(id)]);
        setup.say(registered(id, 8));
        setup.say(page(10, &[id]));
        assert_eq!(commits(next.await), [10]);
    }
    assert!(setup.database.asked.lock().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_page_before_a_repeated_registration_leaves_a_gap_that_is_read() {
    let setup = Setup::new();
    let mut follower = setup.hub.follow(selection("notes"), Version(3));
    assert!(follower.next().now_or_never().is_none());
    let id = setup.registered()[0];
    setup.say(registered(id, 3));
    setup.say(Notice::Broken(outage()));
    assert!(follower.next().now_or_never().is_none());
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(follower.next().now_or_never().is_none());
    setup.say(page(6, &[]));
    setup.say(registered(id, 6));
    setup.database.feeds.lock().push_back(direct(3, 6));
    assert_eq!(commits(follower.next().await), [6]);
    assert_eq!(*setup.database.asked.lock(), [3]);
}

#[tokio::test(start_paused = true)]
async fn an_outage_that_does_not_end_reaches_every_waiter_and_the_next_wait_tries_again() {
    let setup = Setup::new();
    let (mut one, mut two) = (setup.hub.follow(selection("notes"), Version(3)), setup.hub.follow(selection("tasks"), Version(3)));
    let breaks = async {
        for _ in 0..4 {
            tokio::time::sleep(Duration::from_secs(2)).await;
            setup.say(Notice::Broken(outage()));
        }
    };
    let (first, second, ()) = join!(one.next(), two.next(), breaks);
    assert_eq!((first, second), (Err(outage()), Err(outage())));
    setup.asked();
    assert!(one.next().now_or_never().is_none());
    assert_eq!(setup.asked().first(), Some(&Asked::Open(3)));
}

#[tokio::test(start_paused = true)]
async fn a_restore_moves_the_followers_and_they_register_again() {
    let setup = Setup::new();
    let mut follower = setup.hub.follow(selection("notes"), Version(3));
    let mut behind = setup.hub.follow(selection("notes"), Version(2));
    assert!(follower.next().now_or_never().is_none());
    let id = setup.registered()[0];
    let end = CursorEnd::Restored(LastRestore { cap: Version(1), at: Version(9), cap_time: None });
    setup.say(registered(id, 3));
    setup.say(Notice::Ended(end));
    assert_eq!(follower.next().await, Ok(Followed::Ended(end)));
    assert_eq!(follower.covered_through(), Version(9));
    assert!(setup.database.asked.lock().is_empty());
    assert!(follower.next().now_or_never().is_none());
    assert_eq!(setup.asked(), [Asked::Open(9), Asked::Register(id)]);
    // This one stood elsewhere, so only the database knows what the restore means for it.
    let CursorEnd::Restored(restore) = end else { panic!() };
    setup.database.feeds.lock().push_back(Feed::Restored(restore));
    assert_eq!(behind.next().await, Ok(Followed::Ended(end)));
    assert_eq!(*setup.database.asked.lock(), [2]);
}

#[tokio::test(start_paused = true)]
async fn an_expired_follower_says_so_until_it_resumes() {
    let setup = Setup::new();
    let mut follower = setup.hub.follow(selection("notes"), Version(3));
    assert!(follower.next().now_or_never().is_none());
    let end = CursorEnd::Expired(Rebuild { at_least: Some(Version(20)), last_restore: None });
    setup.say(registered(setup.registered()[0], 3));
    setup.say(Notice::Ended(end));
    assert_eq!(follower.next().await, Ok(Followed::Ended(end)));
    assert_eq!(follower.next().await, Ok(Followed::Ended(end)));
    follower.resume(Version(21));
    assert!(follower.next().now_or_never().is_none());
    assert_eq!(setup.asked().first(), Some(&Asked::Open(21)));
}

#[tokio::test(start_paused = true)]
async fn a_selection_that_the_stream_refuses_is_followed_apart() {
    let setup = Setup::new();
    let mut follower = setup.hub.follow(selection("notes"), Version(3));
    assert!(follower.next().now_or_never().is_none());
    setup.say(Notice::Refused { id: setup.registered()[0], anomaly: outage() });
    setup.database.feeds.lock().extend([direct(3, 5), direct(5, 7)]);
    assert_eq!(commits(follower.next().await), [5]);
    assert_eq!(commits(follower.next().await), [7]);
    assert_eq!(*setup.database.asked.lock(), [3, 5]);
}

#[tokio::test(start_paused = true)]
async fn a_new_selection_reaches_a_stream_that_another_follower_drives() {
    let setup = Setup::new();
    let mut one = setup.hub.follow(selection("notes"), Version(3));
    let mut driving = Box::pin(one.next());
    assert!(poll!(&mut driving).is_pending());
    let notes = setup.registered()[0];
    setup.say(registered(notes, 3));
    let mut two = setup.hub.follow(selection("tasks"), Version(3));
    assert!(poll!(&mut driving).is_pending());
    let id = setup.registered()[0];
    setup.say(registered(id, 3));
    setup.say(page(4, &[id]));
    let mut waiting = Box::pin(two.next());
    assert!(poll!(&mut waiting).is_pending());
    assert!(poll!(&mut driving).is_pending());
    assert_eq!(commits(waiting.await), [4]);

    let _third = setup.hub.follow(selection("users"), Version(4));
    setup.say(page(5, &[notes]));
    assert_eq!(commits(driving.now_or_never().expect("the ready page survives the order")), [5]);
    assert!(matches!(setup.asked()[..], [Asked::Register(_)]));
}

#[tokio::test(start_paused = true)]
async fn the_last_follower_ends_the_stream_and_an_earlier_one_only_its_interest() {
    let setup = Setup::new();
    let mut one = setup.hub.follow(selection("notes"), Version(3));
    let two = setup.hub.follow(selection("tasks"), Version(3));
    assert!(one.next().now_or_never().is_none());
    let ids = setup.registered();
    drop(two);
    assert!(one.next().now_or_never().is_none());
    assert!(matches!(setup.asked()[..], [Asked::Unregister(id)] if ids.contains(&id)));
    drop(one);
    assert!(setup.streams.notices.lock().as_ref().is_some_and(mpsc::UnboundedSender::is_closed));
}

#[tokio::test(start_paused = true)]
async fn a_follower_that_does_not_read_keeps_a_bounded_number_of_commits() {
    let setup = Setup::new();
    let mut reader = setup.hub.follow(selection("notes"), Version(0));
    let mut idle = setup.hub.follow(selection("notes"), Version(0));
    assert!(reader.next().now_or_never().is_none());
    let id = setup.registered()[0];
    setup.say(registered(id, 0));
    for at in 1..=300 {
        setup.say(page(at, &[id]));
        assert_eq!(commits(reader.next().await), [at]);
    }
    setup.database.feeds.lock().push_back(direct(0, 100));
    assert_eq!(commits(idle.next().await), [100]);
    assert_eq!(commits(idle.next().await), (101..=300).collect::<Vec<_>>());
}

#[tokio::test(start_paused = true)]
async fn the_selection_that_holds_the_most_is_the_one_that_reads_the_history() {
    let setup = Setup::new();
    let [mut large, mut small, mut driver] = ["notes", "tasks", "users"].map(|table| setup.hub.follow(selection(table), Version(3)));
    assert!(driver.next().now_or_never().is_none());
    let ids = setup.registered();
    for &id in &ids { setup.say(registered(id, 3)); }
    for (at, id, bytes) in [(4, ids[0], state::KEPT_BYTES / 4 * 3), (5, ids[1], state::KEPT_BYTES / 2)] {
        let event = ChangeEvent::ErasedRange { table: TableName::new("app", "notes").unwrap(), place: vec![0; bytes], id: Vec::new(), end: None };
        let commits = vec![ChangeGroup { at: Version(at), events: vec![InterestEvent { interest: id, event }] }];
        setup.say(Notice::Page(InterestPage { through: cut(at), commits }));
    }
    assert!(driver.next().now_or_never().is_none());
    assert_eq!(commits(small.next().await), [5]);
    assert!(setup.database.asked.lock().is_empty());
    setup.database.feeds.lock().push_back(direct(3, 4));
    assert_eq!(commits(large.next().await), [4]);
    assert_eq!(*setup.database.asked.lock(), [3]);
}

#[tokio::test(start_paused = true)]
async fn an_order_past_the_credit_of_the_stream_waits_for_an_answer() {
    let setup = Setup::new();
    let mut followers: Vec<_> = (0..COMMANDS_IN_FLIGHT + 2).map(|at| setup.hub.follow(selection(&format!("t{at}")), Version(3))).collect();
    assert!(followers[0].next().now_or_never().is_none());
    let sent = setup.registered();
    assert_eq!(sent.len(), COMMANDS_IN_FLIGHT);
    drop(followers.remove(1));
    assert!(followers[0].next().now_or_never().is_none());
    assert!(setup.asked().is_empty(), "every credit is out");
    setup.say(registered(sent[0], 3));
    setup.say(Notice::Refused { id: sent[2], anomaly: outage() });
    setup.say(registered(sent[3], 3));
    assert!(followers[0].next().now_or_never().is_none());
    let asked = setup.asked();
    assert!(matches!(asked[..], [Asked::Register(_), Asked::Register(_), Asked::Unregister(id)] if id == sent[1]), "{asked:?}");
}

#[tokio::test(start_paused = true)]
async fn an_interest_that_the_stream_drops_goes_on_apart_and_the_others_stay() {
    let setup = Setup::new();
    let (mut one, mut two) = (setup.hub.follow(selection("notes"), Version(3)), setup.hub.follow(selection("tasks"), Version(3)));
    assert!(one.next().now_or_never().is_none());
    let ids = setup.registered();
    for &id in &ids { setup.say(registered(id, 3)); }
    setup.say(page(6, &[]));
    setup.say(Notice::Dropped { id: ids[0], anomaly: outage() });
    setup.say(page(8, &[ids[1]]));
    assert_eq!(commits(two.next().await), [8]);
    setup.database.feeds.lock().push_back(direct(6, 9));
    assert_eq!(commits(one.next().await), [9]);
    assert_eq!(*setup.database.asked.lock(), [6]);
}

#[tokio::test(start_paused = true)]
async fn a_version_without_a_change_is_reached() {
    let setup = Setup::new();
    let mut follower = setup.hub.follow(selection("notes"), Version(3));
    let mut reached = Box::pin(follower.through(Version(8)));
    assert!(poll!(&mut reached).is_pending());
    setup.say(registered(setup.registered()[0], 3));
    setup.say(page(6, &[]));
    assert!(poll!(&mut reached).is_pending());
    setup.say(page(9, &[]));
    assert_eq!(reached.await, Ok(None));
    assert_eq!(follower.covered_through(), Version(9));
}

#[tokio::test(start_paused = true)]
async fn one_wake_names_every_selection_that_one_page_touches() {
    let setup = Setup::new();
    let mut subscription = setup.hub.subscribe(["notes", "tasks", "users"].map(selection), Version(3));
    assert!(subscription.wake().now_or_never().is_none());
    let ids = setup.registered();
    for &id in &ids { setup.say(registered(id, 3)); }
    setup.say(page(5, &[ids[0], ids[2]]));
    let touched = Touched { at: cut(5), selections: BTreeSet::from([0, 2]) };
    assert_eq!(subscription.wake().await, Ok(Wake::Touched(touched)));
    assert_eq!(subscription.covered_through(), Some(Version(5)));
    let mut waiting = Box::pin(subscription.wake());
    assert!(poll!(&mut waiting).is_pending());
    setup.say(page(6, &[ids[1], ids[2]]));
    drop(waiting);
    let next = Touched { at: cut(6), selections: BTreeSet::from([1, 2]) };
    assert_eq!(subscription.wake().now_or_never(), Some(Ok(Wake::Touched(next))));
    assert_eq!(subscription.covered_through(), Some(Version(6)));
    assert!(subscription.wake().now_or_never().is_none());
    assert!(setup.asked().is_empty());
}

#[tokio::test(start_paused = true)]
async fn resuming_a_window_keeps_its_first_deadline_and_leaves_a_tied_page_for_the_next_wake() {
    use tokio::time::{Instant, sleep_until};

    let setup = Setup::new();
    let mut subscription = setup.hub.subscribe(["notes", "tasks"].map(selection), Version(3));
    assert!(subscription.wake().now_or_never().is_none());
    let ids = setup.registered();
    for &id in &ids { setup.say(registered(id, 3)); }

    let window = Duration::from_millis(50);
    let start = Instant::now();
    setup.say(page(5, &[ids[0]]));
    let mut gathering = Box::pin(subscription.wake_within(window));
    assert!(poll!(&mut gathering).is_pending());

    sleep_until(start + window / 2).await;
    setup.say(page(6, &[ids[1]]));
    assert!(poll!(&mut gathering).is_pending());
    drop(gathering);

    let mut gathering = Box::pin(subscription.wake_within(window * 2));
    assert!(poll!(&mut gathering).is_pending());

    sleep_until(start + window).await;
    setup.say(page(7, &ids));
    let touched = Touched { at: cut(6), selections: BTreeSet::from([0, 1]) };
    assert_eq!(gathering.now_or_never(), Some(Ok(Wake::Touched(touched))));
    let next = Touched { at: cut(7), selections: BTreeSet::from([0, 1]) };
    assert_eq!(subscription.wake().now_or_never(), Some(Ok(Wake::Touched(next))));
}

#[tokio::test(start_paused = true)]
async fn a_restore_wakes_a_subscription_once_and_arms_it_again() {
    let setup = Setup::new();
    let mut subscription = setup.hub.subscribe(["notes", "tasks"].map(selection), Version(3));
    assert!(subscription.wake().now_or_never().is_none());
    let end = CursorEnd::Restored(LastRestore { cap: Version(1), at: Version(9), cap_time: None });
    setup.say(Notice::Ended(end));
    assert_eq!(subscription.wake().await, Ok(Wake::Ended(end)));
    assert!(subscription.wake().now_or_never().is_none());
    assert_eq!(setup.asked().iter().rev().find(|asked| matches!(asked, Asked::Open(_))), Some(&Asked::Open(9)));
    assert_eq!(subscription.covered_through(), Some(Version(9)));
}

#[tokio::test(start_paused = true)]
async fn replay_cannot_skip_a_gap_or_move_the_cursor_on_error() {
    let setup = Setup::new();
    let mut reader = setup.hub.follow(selection("notes"), Version(3));
    assert!(reader.next().now_or_never().is_none());
    setup.say(Notice::Refused { id: setup.registered()[0], anomaly: outage() });
    setup.database.feeds.lock().extend([direct(4, 6), direct(3, 6)]);
    assert!(reader.next().await.is_err());
    assert_eq!(reader.covered_through(), Version(3));
    assert_eq!(commits(reader.next().await), [6]);
    assert_eq!(*setup.database.asked.lock(), [3, 3]);
}

#[tokio::test(start_paused = true)]
async fn a_cancelled_coalescing_wait_leaves_its_wake_for_an_ordinary_wait() {
    let setup = Setup::new();
    let mut reader = setup.hub.subscribe([selection("notes")], Version(3));
    assert!(reader.wake().now_or_never().is_none());
    let id = setup.registered()[0];
    setup.say(registered(id, 3));
    setup.say(page(4, &[id]));
    assert!(reader.wake_within(Duration::from_secs(2)).now_or_never().is_none());
    assert_eq!(reader.wake().await, Ok(Wake::Touched(Touched { at: cut(4), selections: [0].into() })));
}

#[tokio::test(start_paused = true)]
async fn overlapping_selections_deliver_each_fragment_once_in_a_whole_commit() {
    let setup = Setup::new();
    let mut other = selection("notes");
    other.partition_in.insert(b"one".to_vec());
    let mut many = setup.hub.follow_many([selection("notes"), other], Version(2)).unwrap();
    assert!(many.next().now_or_never().is_none());
    let ids = setup.registered();
    for &id in &ids { setup.say(registered(id, 2)); }
    setup.say(page(4, &[ids[0], ids[1], ids[1]]));
    let Followed::Page(page) = many.next().await.unwrap() else { panic!("expected a page") };
    assert_eq!(page.commits.len(), 1);
    assert_eq!(page.commits[0].events, [event(), event()]);
    assert_eq!(many.covered_through(), Version(4));
}

#[tokio::test(start_paused = true)]
async fn suspend_expires_a_copy_immediately_and_wakes_the_idle_reaper_and_view() {
    use rtdb_client_api::{ReadAt, Verify, ViewDef, ViewKind, ViewRequest};
    use rtdb_effects::deterministic::SuspendClock;
    let clock = Arc::new(SuspendClock::default());
    let database = Arc::new(Listed::default());
    database.heads.lock().extend([3, 5]);
    let hub = InterestHub::new(database, Effects { clock: clock.clone(), entropy: Arc::new(NoDraw) });
    let lifetime = Duration::from_secs(60);
    let value = hub.perishable(3, lifetime).unwrap();
    let idle = hub.perishable(4, lifetime).unwrap();
    let weak = Arc::downgrade(&idle.current().unwrap());
    let mut view = hub.subscribe_view(ViewRequest {
        at: ReadAt::Head, selected: selection("notes").predicate(), scope: vec![], expect_versions: None, verify: Verify::No,
        view: ViewDef { name: "newest".into(), scope: vec![], kind: ViewKind::TopK { order: vec!["at".into()], descending: true, limit: 3 } },
    }, lifetime).unwrap();
    assert_eq!(view.next().await.unwrap().cut, cut(3));
    let refresh = view.next();
    tokio::pin!(refresh);
    assert!(poll!(&mut refresh).is_pending());
    tokio::task::yield_now().await;
    clock.suspend(lifetime);
    assert!(value.current().is_none());
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert!(weak.upgrade().is_none());
    assert_eq!(refresh.now_or_never().unwrap().unwrap().cut, cut(5));
}

#[tokio::test(start_paused = true)]
async fn an_idle_copy_is_reaped_without_another_read() {
    let setup = Setup::new();
    let value = setup.hub.perishable(vec![3], Duration::from_secs(1)).unwrap();
    let weak = Arc::downgrade(&value.current().unwrap());
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(weak.upgrade().is_none());
    assert!(value.current().is_none());
}

#[tokio::test(start_paused = true)]
async fn head_readers_share_samples_skip_quiet_rounds_and_reject_regression() {
    let setup = Setup::new();
    setup.database.heads.lock().extend([3, 3, 7, 6, 8]);
    let mut a = setup.hub.watch_head(Duration::from_secs(1)).unwrap();
    let mut b = setup.hub.watch_head(Duration::from_secs(1)).unwrap();
    assert_eq!(a.next().await, Ok(cut(3)));
    assert_eq!(b.next().await, Ok(cut(3)));
    assert_eq!(a.next().await, Ok(cut(7)));
    assert_eq!(b.next().await, Ok(cut(7)));
    assert!(a.next().await.is_err());
    assert_eq!(a.next().await, Ok(cut(8)));
}

#[tokio::test(start_paused = true)]
async fn a_view_refreshes_on_a_selected_change_and_after_idle_expiry() {
    use rtdb_client_api::{ReadAt, Verify, ViewDef, ViewKind, ViewRequest};
    let setup = Setup::new();
    setup.database.heads.lock().extend([3, 5, 6]);
    let request = ViewRequest {
        at: ReadAt::Head, selected: selection("notes").predicate(), scope: vec![], expect_versions: None, verify: Verify::No,
        view: ViewDef { name: "newest".into(), scope: vec![], kind: ViewKind::TopK { order: vec!["at".into()], descending: true, limit: 3 } },
    };
    let mut view = setup.hub.subscribe_view(request, Duration::from_secs(2)).unwrap();
    assert_eq!(view.next().await.unwrap().cut, cut(3));
    assert!(view.next().now_or_never().is_none());
    let id = setup.registered()[0];
    setup.say(registered(id, 3));
    setup.say(page(4, &[id]));
    assert_eq!(view.next().await.unwrap().cut, cut(5));
    assert_eq!(view.current().unwrap().cut, cut(5));
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(view.current().is_none());
    assert_eq!(view.next().await.unwrap().cut, cut(6));
}

#[tokio::test(start_paused = true)]
async fn row_watch_replaces_all_selections_at_one_cut_after_an_unnamed_change() {
    use rtdb_client_api::{Answered, ReadAt, query::Answer};
    use rtdb_schema::model::TableDef;
    let setup = Setup::new();
    let mut watch = setup.hub.watch_rows(vec![selection("notes"), selection("tasks")]).unwrap();
    watch.resume(Version(2)).unwrap();
    assert!(watch.next().now_or_never().is_none());
    let ids = setup.registered();
    for &id in &ids { setup.say(registered(id, 2)); }
    setup.say(page(4, &[ids[0]]));
    for (name, at) in [("notes", ReadAt::Head), ("tasks", ReadAt::Exact(Version(5)))] {
        let def = TableDef {
            table: selection(name).table, columns: vec![], indexes: vec![], valid_mode: false.into(),
            expires: false, primary_key: vec!["_id".into()], partition_by: None,
        };
        let answer = Answered { def: Arc::new(def), answer: Answer::Rows { rows: vec![], resume: None }, observation: None, count_contributors: None };
        setup.database.rows.lock().push_back((at, ReadPage { cut: cut(5), answers: vec![answer], versions: None, verified: None }));
    }
    assert_eq!(watch.next().await, Ok(RowUpdate::Snapshot { at: cut(5), rows: vec![vec![], vec![]] }));
    assert_eq!(watch.cursor(), Some(Version(5)));
}

#[test]
fn shared_cuts_keep_the_first_tie_and_include_the_boundary_commit() {
    use super::interests_step as step;
    assert_eq!(step::earlier_page((5, 1), (5, 2)), (5, 1));
    assert_eq!(step::earlier_page((5, 1), (4, 2)), (4, 2));
    assert!(step::complete_commit(5, 5));
    assert!(!step::complete_commit(6, 5));
}

#[test]
fn row_snapshots_require_full_selections_and_matching_progress() {
    use super::interests_step::{self as step, Image};
    assert!(!step::selections_admitted(0, false));
    assert!(!step::selections_admitted(2, true));
    assert!(step::selections_admitted(2, false));
    assert!(step::snapshot_page(true, true, 1));
    assert!(!step::snapshot_page(false, true, 1));
    assert!(!step::snapshot_page(true, false, 1));
    assert!(!step::snapshot_page(true, true, 2));
    assert!(!step::snapshot_answer(true, true));
    assert!(!step::snapshot_answer(false, false));
    assert_eq!(step::snapshot_resume(7, true), None);
    assert_eq!(step::snapshot_resume(7, false), Some(7));
    assert!([Image::Unnamed, Image::Schema, Image::Touched].into_iter().all(step::rebuild_rows));
    assert!(![Image::Row, Image::Range].into_iter().any(step::rebuild_rows));
}

#[test]
fn view_timer_wakes_at_the_earlier_tick_and_keeps_expiry_on_a_tie() {
    use super::interests_step::next_view_check;
    let end = (5_u64, "expiry");
    let wake = |at| next_view_check(end, (at, "watch"), end.0.cmp(&at));
    assert_eq!(wake(4), (4, "watch"));
    assert_eq!(wake(5), end);
    assert_eq!(wake(6), end);
}

#[test]
fn view_and_head_samples_observe_exclusive_lifetimes_and_inclusive_floors() {
    use super::interests_step::{self as step, SampleAge, ViewCut};
    assert!(!step::live_interval(0));
    assert!(step::live_interval(1));
    assert!(!step::reuse_sample(SampleAge::Initial { elapsed: 3, period: 3 }));
    assert!(step::reuse_sample(SampleAge::Initial { elapsed: 2, period: 3 }));
    assert!(!step::reuse_sample(SampleAge::Scheduled { remaining: 1 }));
    assert!(step::reuse_sample(SampleAge::Scheduled { remaining: 0 }));
    assert!(!step::admits_view(false, ViewCut::Head, 4));
    assert!(!step::admits_view(true, ViewCut::Exact(3), 4));
    assert!(step::admits_view(true, ViewCut::AtLeast(3), 3));
    assert!(!step::admits_view(true, ViewCut::AtLeast(3), 2));
}

#[test]
fn head_envelope_precedes_regression_and_time_may_change_on_a_new_basis() {
    use super::interests_step::{HeadReply, PriorHead, head_reply};
    let prior = |same_basis| Some(PriorHead { version: 3, same_basis, same_time: false });
    assert!(matches!(head_reply(false, 0, 2, prior(false)), HeadReply::Malformed));
    assert!(matches!(head_reply(true, 1, 2, prior(false)), HeadReply::Malformed));
    assert!(matches!(head_reply(true, 0, 2, prior(false)), HeadReply::Regressed));
    assert!(matches!(head_reply(true, 0, 3, prior(true)), HeadReply::Regressed));
    assert!(matches!(head_reply(true, 0, 4, prior(false)), HeadReply::Accept));
}

#[test]
fn view_refresh_preserves_the_deadline_floor_but_follows_a_restore_back() {
    use super::interests_step::{Refresh, refresh_floor};
    assert_eq!(refresh_floor(7, Refresh::Deadline), Some(7));
    assert_eq!(refresh_floor(7, Refresh::Touched(9)), Some(9));
    assert_eq!(refresh_floor(7, Refresh::Restored(3)), Some(3));
    assert_eq!(refresh_floor(7, Refresh::Expired(Some(4))), Some(4));
    assert_eq!(refresh_floor(7, Refresh::Expired(None)), None);
}
