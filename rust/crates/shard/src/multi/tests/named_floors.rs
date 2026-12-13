//! R76: a named history hold is every owner's own durable floor. Home's floor mail hands each owner the whole set of the database's
//! live named holds; the owner keeps it in its own stream ([`ShardWriter::take_named_floors`]), so its own trim honours it past the
//! 600 s a read lease lasts, whatever home answers; a move hands it to the receiver before its `Adopted` (`topology.rs`), a retirement
//! gives the places back to home, whose record is the floor, and a release frees it at every owner.
//!
//! Unrun (no build in this lane). Guessed fixtures, marked GUESS: the hold's keeper times ([`TIME`], [`DAY`]) lie far past any test
//! witness and inside the history window; its cursor 1, recorded at 2, lies below every control frame an owner appends here.

use std::{collections::BTreeSet, time::{Duration, Instant}};

use rtdb_fold_persisted::{catalog::{ShardRoot, root_name, shard_catalog_id}, sections::HistoryPin};
use rtdb_value::object::ObjectRef;
use crate::NamedFloors;
use uuid::Uuid;

use super::placed::defined_over;
use super::remote_topology::{HOME_DATABASE, Loopback};
use super::topology::ok;
use super::*;
use crate::multi::remote::seated::{ListedRoot, SeatedTrim, deliver_floors};
use crate::{HomeSide, READ_LEASE_MAX, prepare_own};

/// GUESS: a keeper time far past any witness a test folds.
const TIME: i64 = 4_000_000_000_000_000;
/// One day of keeper time, well inside the history window.
const DAY: i64 = 86_400_000_000;

/// The feed hold `feed` from cursor `after`, recorded by home's writer at `at`.
pub(super) fn feed(after: u64, at: u64) -> HistoryPin {
    HistoryPin {
        name: "feed".into(), time: TIME, expires: TIME + DAY, after: Some(Version(after)), original_at: Some(Version(at)), cursor_started: None,
    }
}

/// The whole set `floors`, stamped `through`.
pub(super) fn holding(through: u64, floors: Vec<HistoryPin>) -> NamedFloors { NamedFloors { through: Version(through), floors } }

const SHARD: ShardId = ShardId(1);

/// Shard 1 over its own database, as seated_trim's fixture: its writer under epoch 1 over the seam, and its trim.
struct Seated {
    loopback: Loopback,
    writer: ShardWriter,
    trim: SeatedTrim,
    database: Uuid,
    home: Arc<dyn HomeSide>,
}

async fn seated() -> Seated {
    let loopback = Loopback::new();
    let ports = loopback.staged(2).await;
    let writer = loopback.database.writer_on(SHARD, 1, Arc::clone(&ports[&SHARD]) as Arc<dyn ShardPort>).await;
    let database = loopback.database_of(1);
    let since = loopback.database.home.placement().stream_of(SHARD).map_or(Version(0), |stream| Version(stream.since));
    let view = Arc::new(crate::multi::sharded::AtRestHome {
        head: writer.head().clone(),
        tail: Arc::new(crate::ReadTail(Arc::clone(&loopback.database.log) as Arc<dyn HomeLog>)),
    });
    let trim = SeatedTrim::new(loopback.shards(), view, database, since);
    let home = loopback.side(&loopback.database.home);
    Seated { loopback, writer, trim, database, home }
}

impl Seated {
    async fn write(&mut self, first: u8, frames: u8) {
        for key in first..first + frames {
            version(&self.writer.transact(&[delete(&[key; 16], ONE)]).await[0]);
        }
    }

    /// The root a flush through the shard's last frame publishes, without files.
    fn root(&self) -> ShardRoot {
        let (frontier, lsn) = self.writer.last_frame().expect("the shard noted its last frame");
        let catalog = shard_catalog_id(self.writer.head().catalog().database_id(), SHARD);
        ShardRoot {
            shard: SHARD, places: Vec::new(),
            root: ObjectRef { name: root_name(catalog, rtdb_value::coord::Lsn(lsn.0)), digest: [7; 32] },
            frontier, through: rtdb_value::coord::Lsn(lsn.0),
        }
    }

    fn held(&self) -> usize { self.loopback.databases.frames(self.database).expect("the database exists").len() }

    async fn trim_below_newest(&self, listed: &ListedRoot) {
        let root = self.root();
        self.loopback.database.home.roots_listed(std::slice::from_ref(&root));
        listed.record(self.writer.epoch(), &root);
        self.trim.after(listed, &self.writer, &*self.home).await;
    }
}

/// R76: a read lease over the owner lapses at its 600 s maximum and home's read floor holds nothing more, yet a seated owner that
/// took a named hold into its own stream never trims a frame above the hold's cursor; the release it takes lets the trim go on.
#[tokio::test]
async fn a_seated_owner_never_trims_below_a_named_hold_after_the_read_lease_maximum_and_a_release_frees_it() {
    let mut seated = seated().await;
    seated.write(0, 6).await;
    let home = Arc::clone(&seated.loopback.database.home);
    if let Some(then) = Instant::now().checked_sub(READ_LEASE_MAX + Duration::from_secs(1)) {
        let _lapsed = home.take_read_lease_at(BTreeSet::from([SHARD]), Version(1), || then).await.unwrap();
    }
    assert_eq!(home.read_floor(SHARD), None, "the lease lapsed at its maximum: home's read floor holds nothing");

    seated.writer.take_named_floors(&holding(9, vec![feed(1, 2)])).await.unwrap();
    assert_eq!(seated.writer.named_floor(), Some(Version(1)), "the owner keeps the hold in its own stream");
    let before = seated.held();
    let listed = ListedRoot::default();
    seated.trim_below_newest(&listed).await;
    assert_eq!(seated.held(), before, "no trim drops a frame above the hold's cursor, past the lease's 600 s");

    seated.writer.take_named_floors(&holding(10, Vec::new())).await.unwrap();
    assert_eq!(seated.writer.named_floor(), None, "the release frees the owner's floor");
    seated.trim_below_newest(&listed).await;
    assert_eq!(seated.held(), 0, "once released, the trim goes below the listed root");
}

/// R76: a seated owner's compaction and collection honour its durable floor. The horizon any job at its catalog is planned and
/// published under stays at or below the hold's time, the root image its flush records (which collection's root retirement reads
/// its pins from) keeps the hold, and an owner that already retired the hold's history refuses to take it, so no admission rests
/// on a floor that holds nothing. (Unrun; GUESS: the raised floor folded straight into the owner's head.)
#[tokio::test]
async fn a_seated_owners_compaction_and_collection_never_pass_its_named_floor() {
    let mut seated = seated().await;
    seated.write(0, 2).await;
    seated.writer.take_named_floors(&holding(9, vec![feed(1, 2)])).await.unwrap();
    let head = seated.writer.head().clone();
    assert_eq!(crate::multi::floors::named_floor::owner_horizon(&head.meta, Timestamp(i64::MAX)), Timestamp(TIME),
        "no job at the owner's catalog compacts past the hold's time");
    let image = crate::PlacedHead::open_catalog(&crate::PlacedHead::checkpoint_catalog(head.catalog(), &head.meta).unwrap()).unwrap().expect("the root records the owner's head");
    assert!(image.live_pins(None).any(|(name, pin)| name == "feed" && pin.time == Timestamp(TIME)),
        "the root collection retires roots against keeps the hold");

    let raised = rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryFloorRaised {
        position: Version(5), time: TIME + DAY,
    }).unwrap().into_untyped();
    let meta = head.meta.fold_control(&raised, head.cut().basis.position()).unwrap();
    let retired = crate::multi::floors::named_floor::floor_sections(&meta, &holding(10, vec![HistoryPin { name: "late".into(), ..feed(1, 3) }]), None)
        .unwrap_err();
    assert_eq!(retired.code, rtdb_writer::errors::CUT_RETIRED, "an owner never takes a hold below the history it retired");
}

/// R76: an owner that keeps the set already appends nothing, so a delivery repeated after a lost reply lands once; a hold renewed
/// to a later expiry is taken again, and a hold the owner's own witness already ended is not taken.
#[tokio::test]
async fn taking_the_set_again_lands_nothing_and_a_renewal_is_taken() {
    let mut seated = seated().await;
    seated.write(0, 2).await;
    seated.writer.take_named_floors(&holding(9, vec![feed(1, 2)])).await.unwrap();
    let once = seated.writer.last_frame();
    seated.writer.take_named_floors(&holding(11, vec![feed(1, 2)])).await.unwrap();
    assert_eq!(seated.writer.last_frame(), once, "the owner keeps the set: nothing lands");
    let renewed = HistoryPin { expires: TIME + 2 * DAY, ..feed(1, 2) };
    seated.writer.take_named_floors(&holding(12, vec![renewed])).await.unwrap();
    assert_ne!(seated.writer.last_frame(), once, "a later expiry is taken");
    assert_eq!(seated.writer.head().meta.pin("feed").map(|pin| pin.expires.0), Some(TIME + 2 * DAY));
    let ended = HistoryPin { name: "ended".into(), time: 1, expires: 2, ..feed(1, 3) };
    let before = seated.writer.last_frame();
    seated.writer.take_named_floors(&holding(13, vec![HistoryPin { expires: TIME + 2 * DAY, ..feed(1, 2) }, ended])).await.unwrap();
    assert_eq!(seated.writer.last_frame(), before, "a hold the owner's witness ended holds nothing and is not taken");
}

/// Shard 2 seated on node B over the seam (remote_scope's fixture): the seat pulls the floor mail under its epoch, keeps the set in
/// its own stream and acknowledges its stamp; the hold that posted it is admitted only then.
#[tokio::test]
async fn a_hold_is_admitted_only_once_the_seated_owner_took_it_and_a_release_reaches_it_the_same_way() {
    const SEAT: ShardId = ShardId(2);
    let loopback = Loopback::new();
    let home = &loopback.database.home;
    home.place_seated(vec![quarter(0x80)], SEAT, 1, "node-b".to_owned()).await.unwrap();
    prepare_own(home, SEAT, &*loopback.shards(), HOME_DATABASE, 16).await.unwrap();
    let side = loopback.side(home);
    let port = loopback.node_of(2, Arc::clone(&side)).await;
    let (_coordinator, mut seat) = defined_over(&loopback.database, Some(port as Arc<dyn ShardPort>)).await;

    let stamp = home.post_named_floors(holding(0, vec![feed(1, 2)]));
    let refused = home.await_floors(stamp, Duration::from_millis(10)).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::FLOOR_UNTAKEN, "the seat has not taken the hold: it is not admitted");
    assert!(home.floor_work(SEAT, 2).is_err(), "only the seat under its epoch pulls");

    deliver_floors(&mut seat, &*side).await.unwrap();
    assert_eq!(seat.named_floor(), Some(Version(1)), "the seat keeps the hold in its own stream");
    home.await_floors(stamp, Duration::from_millis(10)).await.unwrap();

    let released = home.post_named_floors(holding(0, Vec::new()));
    assert!(released >= stamp, "a stamp never moves down");
    deliver_floors(&mut seat, &*side).await.unwrap();
    assert_eq!(seat.named_floor(), None, "the release frees the seat's floor");
    home.await_floors(released, Duration::from_millis(10)).await.unwrap();
}

/// R76: a merge gives a retiring owner's places back to home, whose own record is the floor: the hold stays in home's set, and the
/// owner that retired is no longer one an admission waits for.
#[tokio::test]
async fn a_hold_survives_its_owners_retirement_into_home() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], SHARD, 1).await.unwrap();
    let mut home_writer = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = database.writer(SHARD, 1).await;
    let port = database.own_port(SHARD).await;
    ok(one.transact(&[delete(b"a", ONE)]).await);

    let stamp = database.home.post_named_floors(holding(0, vec![feed(1, 2)]));
    one.take_named_floors(&database.home.named_floors()).await.unwrap();
    database.home.floors_taken(SHARD, stamp);
    database.home.await_floors(stamp, Duration::from_millis(10)).await.unwrap();
    assert_eq!(one.named_floor(), Some(Version(1)));

    let giver_root = super::listed_root(&home_writer, one.shard());
    merge_own_into_home(&database.home, &port, database.databases.as_ref(), one, &mut home_writer, giver_root, u64::MAX, None).await.unwrap();
    assert_eq!(database.home.named_floors().floors, vec![feed(1, 2)], "home's set keeps the hold the retired owner held");
    let again = database.home.post_named_floors(database.home.named_floors());
    database.home.await_floors(again, Duration::from_millis(10)).await.unwrap();
}
