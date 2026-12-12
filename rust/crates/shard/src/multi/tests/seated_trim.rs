//! A seated shard trims its own log below the root home lists (SHARD-v2 R1, R4), over the loopback seam of
//! [`remote`](super::remote): the shard's node is the only writer of its database, so nobody else can trim it, and home's
//! trim of the shards it runs ([`Sharded::trim_own`]) never sees it.

use std::time::Duration;

use rtdb_fold_persisted::catalog::{ShardRoot, root_name, shard_catalog_id};
use rtdb_format::log_record::shard::{HolderSlots, Share, ShareKind, XactOutcome};
use rtdb_value::object::ObjectRef;
use uuid::Uuid;

use super::remote_topology::Loopback;
use super::*;
use crate::multi::collection_evidence::{CurrentIncarnation, ShardStorageView, home_line};
use crate::multi::remote::seated::{ListedRoot, SeatedTrim};
use crate::{HomeSide, OwnStorage};

const SHARD: ShardId = ShardId(1);

/// A seated shard 1 over its own database: its writer under epoch 1, the trim of its database, and the database's id.
struct Seated {
    loopback: Loopback,
    writer: ShardWriter,
    trim: SeatedTrim,
    database: Uuid,
    since: Version,
    /// Home as the shard's node sees it: what the trim asks for the X9 bound.
    home: Arc<dyn HomeSide>,
    /// The shard's own port, through which a test appends the coordinator's `Xact` itself.
    port: Arc<OwnLogPort>,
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
    let port = Arc::clone(&ports[&SHARD]);
    Seated { loopback, writer, trim, database, since, home, port }
}

#[tokio::test]
async fn r120_owner_lease_is_admitted_by_the_installed_writer_and_pins_its_cut() {
    use crate::{OwnerLeaseAction, OwnerLeaseAnswer, OwnerLeaseCut};

    let mut seated = seated().await;
    seated.write(0, 2).await;
    let root = seated.root();
    let cut = OwnerLeaseCut { version: root.frontier, time: seated.writer.head().cut().system_time };
    let placement = seated.writer.epoch();
    let answer = seated.writer.owner_lease(placement, OwnerLeaseAction::Take(cut)).await.unwrap();
    let OwnerLeaseAnswer::Granted(grant) = answer else { panic!("The owner did not grant the lease") };
    assert_eq!(seated.writer.reader().pinned_floor(), Some(cut.version));
    assert_eq!(seated.writer.reader().pinned_floor_time(), Some(cut.time));
    assert!(matches!(seated.writer.owner_lease(placement, OwnerLeaseAction::Renew(grant.key)).await,
        Ok(OwnerLeaseAnswer::Renewed(_))));

    let databases = seated.loopback.shards();
    let _successor = databases.take_over(seated.database).await.unwrap();
    let error = seated.writer.owner_lease(placement, OwnerLeaseAction::Renew(grant.key)).await.unwrap_err();
    assert_eq!(error.code, rtdb_log::errors::WRITER_FENCED);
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

    fn list(&self, listed: &ListedRoot, root: &ShardRoot) {
        self.loopback.database.home.roots_listed(std::slice::from_ref(root));
        listed.record(self.writer.epoch(), root);
    }

    fn held(&self) -> usize { self.loopback.databases.frames(self.database).expect("the database exists").len() }
}

#[tokio::test]
async fn r120_owner_lease_grace_blocks_a_real_seated_trim() {
    use std::time::Instant;
    use crate::{OwnerLeaseEpoch, owner::monitor::owner_leases::RESEAT_TRIM_WAIT};

    let mut seated = seated().await;
    seated.write(0, 3).await;
    let root = seated.root();
    let listed = ListedRoot::default();
    seated.list(&listed, &root);
    let before = seated.held();
    let reader = seated.writer.reader();
    let placement = seated.writer.epoch();
    let installed = Instant::now();

    reader.lock_trim().await.install(OwnerLeaseEpoch { placement, installed: WriterEpoch(10) }, Version(0), installed);
    seated.trim.after(&listed, &seated.writer, seated.home.as_ref()).await;
    assert_eq!(seated.held(), before);
    assert_eq!(reader.lock_trim().await.retained(), Version(0));

    reader.lock_trim().await.install(
        OwnerLeaseEpoch { placement, installed: WriterEpoch(11) }, Version(0), installed - RESEAT_TRIM_WAIT,
    );
    seated.trim.after(&listed, &seated.writer, seated.home.as_ref()).await;
    assert_eq!(seated.held(), 0);
    assert_eq!(reader.lock_trim().await.retained(), root.frontier);
}

#[tokio::test]
async fn a_listed_root_only_seeds_the_last_frame_of_its_own_stream() {
    let mut seated = seated().await;
    let since = seated.since;
    let mut root = ShardRoot {
        shard: SHARD,
        places: Vec::new(),
        root: ObjectRef { name: root_name(seated.writer.head().catalog().database_id(), rtdb_value::coord::Lsn(80)), digest: [7; 32] },
        frontier: since,
        through: rtdb_value::coord::Lsn(80),
    };
    assert!(!seated.writer.note_listed_root(&root, since));
    assert_eq!(seated.writer.last_frame(), None);

    root.frontier = Version(since.0 + 1);
    root.through = rtdb_value::coord::Lsn(1);
    assert!(seated.writer.note_listed_root(&root, since));
    assert_eq!(seated.writer.last_frame(), Some((root.frontier, logkeeper_contract::Lsn(1))));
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
        seated.list(&listed, &root);
        seated.trim.after(&listed, &seated.writer, &*seated.home).await;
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
    seated.trim.after(&listed, &seated.writer, &*seated.home).await;
    assert_eq!(seated.held(), before, "no root is listed: nothing is trimmed");
    // A root that was flushed but whose publication home has not listed is not recorded, so it trims nothing either.
    let _unlisted = seated.root();
    seated.trim.after(&listed, &seated.writer, &*seated.home).await;
    assert_eq!(seated.held(), before);
    seated.list(&listed, &seated.root());
    seated.trim.after(&listed, &seated.writer, &*seated.home).await;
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
    seated.trim.after(&listed, &seated.writer, &*seated.home).await;
    assert_eq!(seated.held(), before, "a root listed at another seat's epoch is not this seat's to trim below");

    seated.list(&listed, &root);
    let pin = seated.writer.reader().pin(root.frontier).await.unwrap();
    seated.trim.after(&listed, &seated.writer, &*seated.home).await;
    assert_eq!(seated.held(), before, "a reader pinned on the shard holds its log");
    drop(pin);
    seated.trim.after(&listed, &seated.writer, &*seated.home).await;
    assert_eq!(seated.held(), 0, "the next flush trims once the pin is released");
    let below = Version(root.frontier.0 - 1);
    assert_eq!(seated.writer.reader().pin(below).await.unwrap_err().code, rtdb_writer::errors::CUT_RETIRED);

    let mut covering_home = seated.root();
    covering_home.frontier = seated.since;
    let other = ListedRoot::default();
    other.record(seated.writer.epoch(), &covering_home);
    seated.write(10, 2).await;
    let kept = seated.held();
    seated.trim.after(&other, &seated.writer, &*seated.home).await;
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
    seated.list(&listed, &root);
    seated.trim.after(&listed, &seated.writer, &*seated.home).await;

    let view = |storage: OwnStorage| ShardStorageView {
        current: Some(CurrentIncarnation { storage: Some(storage), since: seated.since, root: Some(root.clone()), frames: None }),
        retired: Vec::new(),
    };
    let databases = seated.loopback.shards();
    let before = databases.storage(seated.database).await.unwrap();
    assert_eq!(home_line(&view(before), Version(root.frontier.0 + 10)), Some(seated.since),
        "trimmed but not yet collected: the evidence names only the Stream's version");
    seated.loopback.databases.collect_below(seated.database, logkeeper_contract::Lsn(root.through.0 + 1));
    let after = databases.storage(seated.database).await.unwrap();
    assert_eq!(home_line(&view(after), Version(root.frontier.0 + 10)), Some(root.frontier),
        "collected past the root's through: the shard has collected below the root's frontier, so the receipt can settle");
}

// SHARD-v2 §4 X9: a coordinator trims `Xact(v)` only once every participant's copy is durable. The fixtures below are
// guesses (written unrun): shard 1 coordinates over itself and home, whose copy lands once the `Xact` is decided.

/// The transaction shard 1 coordinates over itself and home, granted through its own port: `(v, v + 1)`, and the slots
/// Home's take reserved for home, its holder (R87 X1-S).
async fn coordinate(seated: &Seated) -> (ShardGrant, HolderSlots) {
    let ask = XactAsk { guards: std::collections::BTreeSet::new(), vector_seen: 0, span: None, joined: Vec::new(),
        shard: SHARD, epoch: 1, home_epoch: HOME_EPOCH, globals_through: Version(0),
        applied_through: seated.writer.applied_through(),
        ask: Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false },
        transaction: [8; 32], participants: std::collections::BTreeSet::from([ShardId::HOME, SHARD]),
        scoped: None,
    };
    let granted = seated.port.grant_xact(ask).await.unwrap();
    let [grant] = granted.grants.as_slice() else { panic!("one grant") };
    (*grant, *granted.holders.get(&ShardId::HOME).expect("Home's take reserved the holder's slots"))
}

/// Appends the coordinator's `Xact` (a `Refuse`: every participant still owes a copy of it) at `v + 1`, and returns the
/// root that covers it: its frontier is the `Xact`'s version.
async fn decide(seated: &Seated, grant: ShardGrant, slots: HolderSlots) -> ShardRoot {
    seated.loopback.database.home.xact_ready(grant.version).await.unwrap();
    let record = Record::Shard(ShardRecord::Xact {
        v: grant.version.0, transaction: [8; 32], coordinator: SHARD, outcome: XactOutcome::Refuse,
        writes: vec![
            Share { kind: ShareKind::Holder(slots), hold: None, shard: ShardId::HOME, payload: vec![], sections: Vec::new() },
            Share { kind: ShareKind::Coordinator, hold: None, shard: SHARD, payload: vec![], sections: Vec::new() },
        ],
        scoped: None,
    });
    let bound = seated.port.submit(FrameBatch {
        terms: Default::default(), shard: SHARD, epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(),
        frames: vec![ShardFrame::record(grant.terminal.unwrap(), record)],
    }).await.unwrap().unwrap();
    let mut root = seated.root();
    root.frontier = bound.through;
    root.through = rtdb_value::coord::Lsn(bound.lsn.0);
    root
}

fn holds_xact(seated: &Seated, v: Version) -> bool {
    seated.loopback.databases.frames(seated.database).expect("the database exists").iter().any(|(_, frame)| {
        matches!(&frame.record, Record::Shard(ShardRecord::Xact { v: named, .. }) if *named == v.0)
    })
}

/// X9, the floor itself (`trim_due`): an open transaction at `v` keeps every root whose frontier reaches its `Xact` at
/// `v + 1`, and lets a root below it trim; once nothing is open any root trims. This is the bound every shard trim takes,
/// home's own and a seated node's.
#[test]
fn the_trim_floor_keeps_the_xact_of_an_open_transaction() {
    use crate::multi::sharded::trim_due;
    let root = |frontier: u64, through: u64| ShardRoot {
        shard: SHARD, places: Vec::new(),
        root: ObjectRef { name: root_name(shard_catalog_id(rtdb_value::coord::SpaceId([0; 32]), SHARD), rtdb_value::coord::Lsn(through)), digest: [7; 32] },
        frontier: Version(frontier), through: rtdb_value::coord::Lsn(through),
    };
    let open = Some(Version(10));
    assert!(!trim_due(&root(11, 40), Version(1), None, false, open), "the root covers the Xact at v + 1 = 11: kept");
    assert!(!trim_due(&root(30, 90), Version(1), None, false, open), "a root past it keeps it too");
    assert!(trim_due(&root(10, 30), Version(1), None, false, open), "a root below the Xact trims what it covers");
    assert!(trim_due(&root(30, 90), Version(1), None, false, None), "once every participant's copy is durable nothing is held");
}

#[tokio::test]
async fn local_xact_floor_keeps_a_decision_when_the_participant_has_only_a_stream_registration() {
    let seated = seated().await;
    let head = seated.writer.head();
    let placement = seated.loopback.database.home.placement();
    let successor_registration = Version(placement.stream_of(SHARD).unwrap().since);
    assert!(successor_registration > Version(0));
    assert!(head.catalog().shard_roots().iter().all(|root| root.shard != SHARD));
    let databases = seated.loopback.shards();
    assert!(crate::own_tail(databases.reader(seated.database).await.unwrap().as_ref(), SHARD, Version(0), Version(u64::MAX)).await.unwrap().is_empty());
    let at = successor_registration.0;
    let decision = CommittedFrame {
        version: Version(at + 1), lsn: logkeeper_contract::Lsn(at + 1), sections: Default::default(),
        record: Record::Shard(ShardRecord::Xact {
            v: at, transaction: [8; 32], coordinator: ShardId::HOME, outcome: XactOutcome::Refuse,
            writes: vec![
                Share { kind: ShareKind::Coordinator, hold: None, shard: ShardId::HOME, payload: vec![], sections: Vec::new() },
                Share {
                    kind: ShareKind::Holder(HolderSlots { held_at: Version(at - 1), terminal_at: Version(at + 2) }),
                    hold: None, shard: SHARD, payload: vec![], sections: Vec::new(),
                },
            ],
            scoped: None,
        }),
    };
    let observed_home = head.clone().with_meta(Arc::new(head.meta.with_shard_placement(placement)));
    let tail = crate::ReadTail(Arc::clone(&seated.loopback.database.log) as Arc<dyn HomeLog>);
    assert_eq!(
        crate::multi::trim::local_xact_floor(ShardId::HOME, &[decision], databases.as_ref(), &observed_home, &tail).await.unwrap(),
        Some(successor_registration),
    );
}

/// X9: shard 1 coordinates `Xact(v)` and home's copy has not landed. The seated trim keeps the segment that holds the
/// `Xact` until home's copy is durable, then drops it.
#[tokio::test]
async fn a_coordinator_keeps_its_xact_until_every_participant_s_copy_is_durable_and_then_trims() {
    let mut seated = seated().await;
    seated.write(0, 3).await;
    let (grant, slots) = coordinate(&seated).await;
    let v = grant.version;
    assert_eq!(seated.loopback.database.home.oldest_pending_copy(SHARD), Some(v), "the granted transaction is open at its coordinator");
    let root = decide(&seated, grant, slots).await;
    let listed = ListedRoot::default();
    seated.list(&listed, &root);

    // While the participant's copy is not durable, the trim keeps the Xact (guarded: home's copy may land at once).
    if seated.loopback.database.home.oldest_pending_copy(SHARD).is_some() {
        seated.trim.after(&listed, &seated.writer, &*seated.home).await;
        assert!(holds_xact(&seated, v), "a participant's copy is not durable: the trim drops no segment holding Xact(v)");
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        while seated.loopback.database.home.oldest_pending_copy(SHARD).is_some() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }).await.expect("home's copy lands once the transaction is decided");
    seated.trim.after(&listed, &seated.writer, &*seated.home).await;
    assert!(!holds_xact(&seated, v), "every participant's copy is durable: the next trim drops the Xact");
}

/// X9, X6, X7: a participant that crashes after the coordinator's trim attempt finds the `Xact` at the coordinator's
/// installed end, and the reseated home does not void the committed transaction.
#[tokio::test]
async fn a_participant_crashing_after_the_coordinator_s_trim_attempt_still_finds_the_xact() {
    let seated = seated().await;
    let (grant, slots) = coordinate(&seated).await;
    let root = decide(&seated, grant, slots).await;
    let listed = ListedRoot::default();
    seated.list(&listed, &root);
    let open = seated.loopback.database.home.oldest_pending_copy(SHARD).is_some();
    seated.trim.after(&listed, &seated.writer, &*seated.home).await;
    if open {
        assert!(holds_xact(&seated, grant.version), "the trim attempt kept the Xact while a copy was owed");
    }
    // Home reseats with the participant gone (guessed fixture, as `cross.rs`'s reseat test): it reads the Xact at the
    // coordinator's installed end.
    let database = &seated.loopback.database;
    let (resume, meta) = HomeResume::of_frames(&database.log.frames(), DbHead::genesis([1; 16])).unwrap();
    let epoch = WriterEpoch(database.home.home_epoch().0 + 1);
    let reseated = Home::resuming(Arc::clone(&database.log) as Arc<dyn HomeLog>, rtdb_history::frame_header::FrameCoordinates::default(), epoch, meta, resume).unwrap();
    database.own_port(SHARD).await.follow(Arc::clone(&reseated)).await.unwrap();
    reseated.resolve_resumed().await.unwrap();
    assert_ne!(reseated.xact_end(grant.version).await.unwrap(), XactEnd::Void,
        "the Xact is found: the participant is not voided out of a decided transaction");
}

// SHARD-v2 ix-interface 2, A21: a pinned cut over an owner its reader cannot pin in memory holds the owner's retention as a read
// lease at home. The fixtures below are guesses (written unrun): the cut's reader is a remote one over the seated shard's
// published head, reaching home through the shard's own port.

/// The reads of a node that holds the seated shard only as a remote owner: its reader's progress is `remote`, published with
/// the head the seat's writer holds.
fn remote_reads(seated: &Seated) -> ShardReads {
    let applied = seated.writer.applied_through();
    let progress = ShardProgress::remote(applied, 1);
    progress.publish(&seated.writer.head().clone(), applied);
    let reader = ShardReader::new(SHARD, HOME_EPOCH, Arc::clone(&seated.port) as Arc<dyn ShardPort>, progress);
    ShardReads {
        readers: std::collections::BTreeMap::from([(SHARD, reader)]),
        placement: seated.loopback.database.home.placement(), born: std::collections::BTreeMap::new(), certificate_logs: None, reaction_deadlines: None, family: crate::FamilyClosure::alone(),
    }
}

/// A cut pins a remote owner, a seated trim during the cut keeps its data, and the release lets the trim proceed.
#[tokio::test]
async fn a_cut_over_a_remote_owner_holds_its_seated_trim_until_it_drops() {
    let mut seated = seated().await;
    seated.write(0, 6).await;
    let before = seated.held();
    let listed = ListedRoot::default();
    let root = seated.root();
    seated.list(&listed, &root);
    let reads = remote_reads(&seated);
    let at = Version(root.frontier.0 - 1);
    let cut = reads.pin_cut(&std::collections::BTreeSet::from([SHARD]), at).await.unwrap();
    assert!(!seated.writer.reader().pinned(), "the cut pins nothing in the seat's memory: the owner is remote to it");
    assert_eq!(seated.loopback.database.home.read_floor(SHARD), Some(at), "its retention is a lease at home");
    cut.require_held().unwrap();

    seated.trim.after(&listed, &seated.writer, &*seated.home).await;
    assert_eq!(seated.held(), before, "a seated trim during the cut keeps the data the cut reads");

    drop(cut);
    tokio::time::timeout(Duration::from_secs(5), async {
        while seated.loopback.database.home.read_floor(SHARD).is_some() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }).await.expect("dropping the cut releases its lease at home");
    seated.trim.after(&listed, &seated.writer, &*seated.home).await;
    assert_eq!(seated.held(), 0, "once the cut is released the trim proceeds");
}

/// ix-placeset (GUESSED: that `seated()` places `SHARD` at epoch 1, as `remote_reads` assumes): a certified follower with no writer
/// builds its shard reads from the heads it folded ([`ShardReads::following`]); a cut over its owner opens through home's port, is
/// admitted under the committed mask the follower's read admission took, and holds the owner's retention as a lease at home.
#[tokio::test]
async fn a_follower_s_shard_reads_pin_a_cut_over_the_owner_it_folded_and_lease_it_at_home() {
    let mut seated = seated().await;
    seated.write(0, 6).await;
    let root = seated.root();
    let applied = seated.writer.applied_through();
    let committed = Arc::new(rtdb_fold_core::erasure::LineageErasures::default());
    let reads = ShardReads::following(
        [(SHARD, seated.writer.head().clone(), applied)], seated.loopback.database.home.placement(), HOME_EPOCH,
        Arc::clone(&seated.port) as Arc<dyn ShardPort>, Arc::clone(&committed),
    ).unwrap();
    assert!(reads.readers[&SHARD].is_remote(), "a follower pins nothing in memory");
    let cut = reads.pin_cut(&std::collections::BTreeSet::from([SHARD]), root.frontier).await.unwrap();
    assert!(Arc::ptr_eq(cut.family(), &committed), "every owner is admitted under the mask the follower's read took");
    assert_eq!(seated.loopback.database.home.read_floor(SHARD), Some(root.frontier), "its retention is a lease at home");
    cut.require_held().unwrap();
}

/// A lease whose holder died expires: home answers no floor, the seated trim proceeds, and a renewal is refused CutRetired.
#[tokio::test]
async fn a_lease_whose_holder_died_expires_and_the_seated_trim_proceeds() {
    use crate::READ_LEASE_TTL;
    let mut seated = seated().await;
    seated.write(0, 6).await;
    let before = seated.held();
    let listed = ListedRoot::default();
    let root = seated.root();
    seated.list(&listed, &root);
    // Taken as of a past instant, so it lapses 300 ms from now without the test waiting out its whole ttl; nothing renews it.
    let past = std::time::Instant::now().checked_sub(READ_LEASE_TTL - Duration::from_millis(300)).expect("the clock is past the ttl");
    let at = Version(root.frontier.0 - 1);
    let grant = seated.loopback.database.home.take_read_lease_at(std::collections::BTreeSet::from([SHARD]), at, || past).await.unwrap();
    seated.trim.after(&listed, &seated.writer, &*seated.home).await;
    assert_eq!(seated.held(), before, "a live lease holds the trim");
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(seated.loopback.database.home.read_floor(SHARD), None, "the holder stopped renewing: the lease lapsed");
    let refused = ShardPort::renew_read_lease(&*seated.port, grant.id).await.unwrap_err();
    assert_eq!(refused.code.name, rtdb_writer::errors::CUT_RETIRED.name, "a lapsed lease is not renewed: its reader may not read the cut");
    seated.trim.after(&listed, &seated.writer, &*seated.home).await;
    assert_eq!(seated.held(), 0, "an expired lease releases its pin: the seated trim proceeds");
}

#[tokio::test]
async fn registered_trim_refuses_a_later_lease_before_the_owner_drops_any_frames() {
    use std::collections::BTreeSet;

    let mut seated = seated().await;
    seated.write(0, 6).await;
    let root = seated.root();
    let listed = ListedRoot::default();
    seated.list(&listed, &root);
    let before = seated.held();
    let below = Version(root.frontier.0 - 1);

    // BeginTrim has returned to the seat. A lease arrives before the physical trim.
    seated.home.begin_trim(SHARD, seated.writer.epoch(), root.frontier).await.unwrap();
    let refused = seated.home.take_read_lease(BTreeSet::from([ShardId::HOME, SHARD]), below).await.unwrap_err();
    assert_eq!(refused.code, rtdb_writer::errors::CUT_RETIRED);
    assert_eq!(seated.held(), before);
    let unrelated = seated.home.take_read_lease(BTreeSet::from([ShardId::HOME]), below).await.unwrap();
    let edge = seated.home.take_read_lease(BTreeSet::from([SHARD]), root.frontier).await.unwrap();

    seated.trim.after(&listed, &seated.writer, &*seated.home).await;
    assert_eq!(seated.held(), 0);
    seated.home.release_read_lease(edge.id).await.unwrap();
    seated.home.release_read_lease(unrelated.id).await.unwrap();
}

#[tokio::test]
async fn an_existing_owner_trim_refuses_a_lease_above_homes_history_floor_after_reseat() {
    use std::collections::BTreeSet;

    let mut seated = seated().await;
    seated.write(0, 6).await;
    let root = seated.root();
    let below = Version(root.frontier.0 - 1);
    // Stand in for a checkpoint left by an owner on the pre-R107 trim path.
    seated.loopback.databases.trim(seated.database, &root, seated.writer.head()).await.unwrap();
    let database = &seated.loopback.database;
    let reseated = reseat_in_memory_home(&database.home, &database.log, DbHead::genesis([1; 16])).unwrap();
    let home = seated.loopback.side(&reseated);
    assert!(reseated.read_floors().is_empty());
    let refused = home.take_read_lease(BTreeSet::from([ShardId::HOME, SHARD]), below).await.unwrap_err();
    assert_eq!(refused.code, rtdb_writer::errors::CUT_RETIRED);
    let grant = home.take_read_lease(BTreeSet::from([SHARD]), root.frontier).await.unwrap();
    home.release_read_lease(grant.id).await.unwrap();
}
