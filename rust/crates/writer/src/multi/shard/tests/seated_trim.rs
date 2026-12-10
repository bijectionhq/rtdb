//! A seated shard trims its own log below the root home lists (SHARD-v2 R1, R4), over the loopback seam of
//! [`remote`](super::remote): the shard's node is the only writer of its database, so nobody else can trim it, and home's
//! trim of the shards it runs ([`Sharded::trim_own`]) never sees it.

use rtdb_fold_persisted::catalog::{ShardRoot, root_name, shard_catalog_id};
use rtdb_value::object::ObjectRef;
use uuid::Uuid;

use super::remote_topology::Loopback;
use super::*;
use crate::multi::shard::collection_evidence::{CurrentIncarnation, ShardStorageView, home_line};
use crate::multi::shard::seated::{ListedRoot, SeatedTrim};
use crate::multi::shard::OwnStorage;

const SHARD: ShardId = ShardId(1);

/// A seated shard 1 over its own database: its writer under epoch 1, the trim of its database, and the database's id.
struct Seated {
    loopback: Loopback,
    writer: ShardWriter,
    trim: SeatedTrim,
    database: Uuid,
    since: u64,
}

async fn seated() -> Seated {
    let loopback = Loopback::new();
    let ports = loopback.staged(2).await;
    let writer = loopback.database.writer_on(SHARD, 1, Arc::clone(&ports[&SHARD]) as Arc<dyn ShardPort>).await;
    let database = loopback.database_of(1);
    let since = loopback.database.home.placement().stream_of(SHARD).map_or(0, |stream| stream.since);
    let trim = SeatedTrim::new(loopback.shards(), database, since);
    Seated { loopback, writer, trim, database, since }
}

impl Seated {
    /// `frames` more writes, each its own frame of the shard's own log.
    async fn write(&mut self, first: u8, frames: u8) {
        for key in first..first + frames {
            version(&self.writer.transact(&[delete(&[key; 16], ONE)]).await[0]);
        }
    }

    /// The root a flush through the shard's last frame publishes, without files: what home lists once it lists it.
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
}

/// SHARD-v2 R1: a seated shard flushes and publishes (home lists the root), then trims, and each round it does so its own
/// log keeps no more than the frames above the last listed root, however many rounds run.
#[tokio::test]
async fn a_seated_shard_trims_below_each_listed_root_and_its_log_stays_bounded() {
    let mut seated = seated().await;
    let listed = ListedRoot::default();
    let round = 4u8;
    for index in 0..5u8 {
        seated.write(index * round, round).await;
        assert!(seated.held() >= usize::from(round), "the round's frames are in the shard's own log");
        let root = seated.root();
        listed.record(seated.writer.epoch(), &root);
        seated.trim.after(&listed, &seated.writer).await;
        assert_eq!(seated.held(), 0, "round {index}: every frame at or below the listed root's through is gone");
    }
}

/// A trim never runs before home lists the root: with nothing recorded as listed, the log keeps every frame, and the first
/// listed root trims it.
#[tokio::test]
async fn a_seated_trim_never_runs_before_home_lists_the_root() {
    let mut seated = seated().await;
    seated.write(0, 6).await;
    let before = seated.held();
    let listed = ListedRoot::default();
    seated.trim.after(&listed, &seated.writer).await;
    assert_eq!(seated.held(), before, "no root is listed: nothing is trimmed");
    // A root that was flushed but whose publication home has not listed is not recorded, so it trims nothing either.
    let _unlisted = seated.root();
    seated.trim.after(&listed, &seated.writer).await;
    assert_eq!(seated.held(), before);
    listed.record(seated.writer.epoch(), &seated.root());
    seated.trim.after(&listed, &seated.writer).await;
    assert_eq!(seated.held(), 0, "once home lists it, the root is trimmed below");
}

/// The floors home's trim takes: a reader pinned on the shard holds its log; a root listed under another seat epoch than the
/// writer's trims nothing (the fence by the seat epoch); a root at or below the shard's `Stream` covers none of its log.
#[tokio::test]
async fn a_seated_trim_waits_for_a_pinned_reader_and_trims_only_for_the_seat_that_listed_the_root() {
    let mut seated = seated().await;
    seated.write(0, 6).await;
    let before = seated.held();
    let listed = ListedRoot::default();
    let root = seated.root();

    listed.record(seated.writer.epoch() + 1, &root);
    seated.trim.after(&listed, &seated.writer).await;
    assert_eq!(seated.held(), before, "a root listed at another seat's epoch is not this seat's to trim below");

    listed.record(seated.writer.epoch(), &root);
    let pin = seated.writer.reader().pin(root.frontier);
    seated.trim.after(&listed, &seated.writer).await;
    assert_eq!(seated.held(), before, "a reader pinned on the shard holds its log");
    drop(pin);
    seated.trim.after(&listed, &seated.writer).await;
    assert_eq!(seated.held(), 0, "the next flush trims once the pin is released");

    let mut covering_home = seated.root();
    covering_home.frontier = Version(seated.since);
    let other = ListedRoot::default();
    other.record(seated.writer.epoch(), &covering_home);
    seated.write(10, 2).await;
    let kept = seated.held();
    seated.trim.after(&other, &seated.writer).await;
    assert_eq!(seated.held(), kept, "a root at or below the Stream names a position of home's log and trims nothing of this one");
}

/// SHARD-v2 R1: the remote shard's collection evidence advances after its trims. Before the collection pass certifies the
/// trimmed positions the shard shows only its `Stream`'s version, so home's floor receipt stays pending; once it does, the
/// root maps it onto its frontier. (The memory database stands in for the Logkeeper head's `collected_before`.)
#[tokio::test]
async fn the_remote_shard_s_collection_evidence_advances_after_its_trims() {
    let mut seated = seated().await;
    seated.write(0, 6).await;
    let listed = ListedRoot::default();
    let root = seated.root();
    listed.record(seated.writer.epoch(), &root);
    seated.trim.after(&listed, &seated.writer).await;

    let view = |storage: OwnStorage| ShardStorageView {
        current: Some(CurrentIncarnation { storage: Some(storage), since: Version(seated.since), root: Some(root.clone()), frames: None }),
        retired: Vec::new(),
    };
    let databases = seated.loopback.shards();
    let before = databases.storage(seated.database).await.unwrap();
    assert_eq!(home_line(&view(before), Version(root.frontier.0 + 10)), Some(rtdb_value::coord::Lsn(seated.since)),
        "trimmed but not yet collected: the evidence names only the Stream's version");
    seated.loopback.databases.collect_below(seated.database, root.through.0 + 1);
    let after = databases.storage(seated.database).await.unwrap();
    assert_eq!(home_line(&view(after), Version(root.frontier.0 + 10)), Some(rtdb_value::coord::Lsn(root.frontier.0)),
        "collected past the root's through: the shard has collected below the root's frontier, so the receipt can settle");
}
