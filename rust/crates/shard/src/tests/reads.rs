//! Fresh reads at N > 1 (SHARD-v1 §4, V5): the O-M1 anomaly, the O-B1 race, and the single-shard base case.

use std::{sync::atomic::{AtomicBool, Ordering}, time::Duration};

use std::collections::BTreeSet;

use tokio::sync::Notify;

use super::*;

/// A shard's own-log port, holding the shard's first grant reply or first frame submission until released: a grant or a
/// frame on the wire.
struct Held {
    port: Arc<dyn ShardPort>,
    shard: ShardId,
    grants: bool,
    armed: AtomicBool,
    entered: Notify,
    release: Notify,
}

impl Held {
    /// Holds `shard`'s first grant after home granted it, before the shard sees it.
    fn grants(port: Arc<dyn ShardPort>, shard: ShardId) -> Arc<Self> { Self::new(port, shard, true) }

    /// Holds `shard`'s first submission of frames before home sees it.
    fn submits(port: Arc<dyn ShardPort>, shard: ShardId) -> Arc<Self> { Self::new(port, shard, false) }

    fn new(port: Arc<dyn ShardPort>, shard: ShardId, grants: bool) -> Arc<Self> {
        Arc::new(Self {
            port, shard, grants, armed: AtomicBool::new(true), entered: Notify::new(), release: Notify::new(),
        })
    }

    async fn hold(&self) {
        if self.armed.swap(false, Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
    }
}

#[async_trait::async_trait]
impl ShardPort for Held {
    async fn grant(&self, ask: GrantAsk) -> Result<Granted> {
        let hold = self.grants && ask.shard == self.shard;
        let granted = self.port.grant(ask).await?;
        if hold {
            self.hold().await;
        }
        Ok(granted)
    }

    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> {
        if !self.grants && batch.shard == self.shard && !batch.frames.is_empty() {
            self.hold().await;
        }
        self.port.submit(batch).await
    }

    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        self.port.forwarded(shard, after, globals_after).await
    }

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        self.port.stream_round(shard, epoch, home_epoch).await
    }

    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.port.completeness(shard, through).await }

    async fn escrow(&self, ask: crate::EscrowAsk) -> Result<rtdb_budget::escrow::Reply> { self.port.escrow(ask).await }
}

/// Places a quarter of the prefix space at shard 1 and the next at shard 2.
async fn two_placed_shards(database: &Database) {
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
}

const PENDING: Duration = Duration::from_millis(50);

#[tokio::test]
async fn m1_a_fresh_read_on_one_shard_includes_its_pending_grant_below_a_write_acknowledged_on_another() {
    let database = Database::new();
    two_placed_shards(&database).await;
    let held = Held::submits(database.port(ShardId(2)).await, ShardId(2));
    let mut a = database.writer(ShardId(1), 1).await;
    let mut b = database.writer_on(ShardId(2), 1, Arc::clone(&held) as Arc<dyn ShardPort>).await;
    let reader = b.reader();

    let batch = [delete(b"nine", TWO)];
    let pending = b.transact(&batch);
    let scenario = async {
        // B was granted its version and has not committed its frame.
        held.entered.notified().await;
        let ten = a.transact(&[delete(b"ten", ONE)]).await;
        let ten = version(&ten[0]);
        // The read begins after A's write was acknowledged: it must see B's lower version.
        let mut read = Box::pin(reader.fresh(None));
        assert!(tokio::time::timeout(PENDING, &mut read).await.is_err(), "the read waits for the grant B requested before it");
        held.release.notify_one();
        (ten, read.await.unwrap())
    };
    let (nine, (ten, at)) = tokio::join!(pending, scenario);
    let nine = version(&nine[0]);
    assert!(nine < ten, "B was granted before A");
    assert!(at >= Version(nine), "the read on B answers at or above B's pending version");
    assert_eq!(b.head().cut().basis.position(), nine);
}

#[tokio::test]
async fn b1_a_fresh_read_across_shards_waits_for_a_grant_on_the_wire() {
    let database = Database::new();
    two_placed_shards(&database).await;
    let held = Held::grants(database.port(ShardId(2)).await, ShardId(2));
    let mut a = database.writer(ShardId(1), 1).await;
    let mut b = database.writer_on(ShardId(2), 1, Arc::clone(&held) as Arc<dyn ShardPort>).await;
    let readers = [a.reader(), b.reader()];

    let batch = [delete(b"nine", TWO)];
    let pending = b.transact(&batch);
    let scenario = async {
        // Home granted B its version; the grant is on the wire.
        held.entered.notified().await;
        let ten = a.transact(&[delete(b"ten", ONE)]).await;
        let ten = version(&ten[0]);
        assert!(!database.home.completeness(ShardId(2), Version(ten)).await.unwrap(),
            "B is not complete through A's version while its lower grant is unwritten (V5)");
        assert!(database.home.completeness(ShardId(1), Version(ten)).await.unwrap(), "A's stream holds its version");
        let mut read = Box::pin(fresh_across(&readers, None));
        assert!(tokio::time::timeout(PENDING, &mut read).await.is_err(), "the read waits for B's grant on the wire");
        held.release.notify_one();
        (ten, read.await.unwrap())
    };
    let (nine, (ten, at)) = tokio::join!(pending, scenario);
    let nine = version(&nine[0]);
    assert!(nine < ten);
    assert_eq!(at, Version(ten), "v_r is the highest head of the touched shards");
    assert!(database.home.completeness(ShardId(2), at).await.unwrap());
}

#[tokio::test]
async fn a_fresh_read_of_one_shard_with_nothing_in_flight_answers_at_its_head_without_waiting() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let written = home.transact(&[delete(b"a", Place::Home), delete(b"b", Place::Home)]).await;
    let head = Version(written.iter().map(version).max().unwrap());
    let reader = home.reader();
    let fresh = tokio::time::timeout(PENDING, reader.fresh(None)).await.expect("nothing to wait for").unwrap();
    assert_eq!(fresh, head);
    assert_eq!(fresh_across(std::slice::from_ref(&reader), None).await.unwrap(), head, "one shard reads as itself");
    assert_eq!(reader.fresh(Some(Version(1))).await.unwrap(), head, "a basis below the head answers at the head");
}

#[tokio::test]
async fn a_fresh_read_at_a_basis_above_the_head_answers_there_once_the_shard_is_complete_through_it() {
    let database = Database::new();
    two_placed_shards(&database).await;
    let mut a = database.writer(ShardId(1), 1).await;
    let b = database.writer(ShardId(2), 1).await;
    let ten = version(&a.transact(&[delete(b"ten", ONE)]).await[0]);
    // B holds nothing at A's version, and no grant of B can fall at or below it.
    assert_eq!(b.reader().fresh(Some(Version(ten))).await.unwrap(), Version(ten));
    // A version no grant has reached yet may still be granted to B: the read gives up after its patience.
    let error = b.reader().with_patience(PENDING).fresh(Some(Version(ten + 100))).await.unwrap_err();
    assert_eq!(error.code, rtdb_writer::errors::INCOMPLETE);
}

#[tokio::test]
async fn a_fenced_writer_answers_no_fresh_read_and_its_unwritten_grant_is_voided_for_completeness() {
    let database = Database::new();
    two_placed_shards(&database).await;
    let one = database.writer(ShardId(1), 1).await;
    let granted = database.port(ShardId(1)).await.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap().grants[0].version;
    assert!(!database.home.completeness(ShardId(1), granted).await.unwrap(), "the grant is neither written nor voided");
    database.home.fence(ShardId(1), None).await.unwrap();
    assert!(database.home.completeness(ShardId(1), granted).await.unwrap(), "the fence voids the old epoch's grant (V5)");
    assert!(is_stale(&one.reader().fresh(None).await.unwrap_err()), "only a current (shard, epoch) answers (V9)");
}

/// An idle shard writes no frame for a read (SHARD-v2 §3): a fresh read on it at a later basis is complete through the
/// basis once home's accounting shows no grant of the shard at or below it, and answers at the basis itself.
#[tokio::test]
async fn a_fresh_read_on_an_idle_shard_answers_at_a_later_basis_without_the_shard_writing_anything() {
    let database = Database::new();
    two_placed_shards(&database).await;
    let mut a = database.writer(ShardId(1), 1).await;
    let b = database.writer(ShardId(2), 1).await;
    let ten = Version(version(&a.transact(&[delete(b"ten", ONE)]).await[0]));
    let frames = database.own_frames(ShardId(2)).len();
    let at = tokio::time::timeout(PENDING, b.reader().fresh(Some(ten))).await.expect("the shard is complete through the basis").unwrap();
    assert_eq!(at, ten, "the read answers at the basis, a version no frame of the idle shard holds");
    assert_eq!(database.own_frames(ShardId(2)).len(), frames, "the idle shard appended nothing");
}

/// A fresh read across shards never answers above the version it checked every touched shard complete through (V5').
#[tokio::test]
async fn a_fresh_read_across_shards_never_answers_above_the_version_it_checked_complete() {
    let database = Database::new();
    two_placed_shards(&database).await;
    let mut a = database.writer(ShardId(1), 1).await;
    let b = database.writer(ShardId(2), 1).await;
    let ten = Version(version(&a.transact(&[delete(b"ten", ONE)]).await[0]));
    let readers = [a.reader().clone(), b.reader().clone()];
    let read = fresh_across(&readers, Some(ten));
    // A writes a frame above the basis while the read runs.
    let write = async { a.transact(&[delete(b"later", ONE)]).await };
    let (at, write) = tokio::join!(read, write);
    let (at, later) = (at.unwrap(), Version(version(&write[0])));
    assert!(at >= ten, "a version at or above A's first write");
    assert!(at < later || at == later, "above the basis only where the read had checked every shard through that frame");
    for shard in [ShardId(1), ShardId(2)] {
        assert!(database.home.completeness(shard, at).await.unwrap(), "every touched shard is complete through the answer");
    }
}

/// The reads of a database whose shard writers are `readers`, over home's placement map as it stands.
fn reads_of(database: &Database, readers: impl IntoIterator<Item = ShardReader>) -> ShardReads {
    ShardReads {
        readers: readers.into_iter().map(|reader| (reader.shard(), reader)).collect(),
        placement: database.home.placement(),
        born: std::collections::BTreeMap::new(),
    }
}

#[tokio::test]
async fn the_owner_of_a_moved_place_changes_at_the_place_version_and_a_failover_changes_its_epoch() {
    let database = Database::new();
    two_placed_shards(&database).await;
    let tail = Place::At([0x70, 0, 0, 0]);
    let split = database.home.place(vec![tail_of_one()], ShardId(3), 1).await.unwrap().through;
    let failover = database.home.place(vec![quarter(0x80)], ShardId(2), 2).await.unwrap().through;
    let reads = reads_of(&database, []);
    let before = Version(split.0 - 1);
    assert_eq!(reads.owner_at(tail.anchor_cell(), before).unwrap().shard, ShardId(1), "the moved place had its giver before the Place version");
    assert_eq!(reads.owner_at(tail.anchor_cell(), split).unwrap().shard, ShardId(3), "and its receiver from it");
    assert_eq!(reads.owner_at(tail.anchor_cell(), split).unwrap().epoch, Some(1));
    assert_eq!(reads.owner_at(ONE.anchor_cell(), split).unwrap().shard, ShardId(1), "a place the Place left alone keeps its owner");
    assert_eq!(reads.owner_at(TWO.anchor_cell(), Version(failover.0 - 1)).unwrap().epoch, Some(1));
    assert_eq!(reads.owner_at(TWO.anchor_cell(), failover).unwrap().epoch, Some(2), "a failover is a Place over the same ranges at epoch + 1");
    assert_eq!(reads.owner_at(TWO.anchor_cell(), failover).unwrap().shard, ShardId(2));
    assert_eq!(reads.owner_at(Place::Home.anchor_cell(), failover).unwrap().shard, ShardId::HOME);
}

#[tokio::test]
async fn a_deadline_resolves_to_the_owner_of_its_place_at_home_s_head_whichever_shard_armed_it() {
    let database = Database::new();
    two_placed_shards(&database).await;
    let tail = Place::At([0x70, 0, 0, 0]);
    let home = uuid::Uuid::from_u128(0x7001);
    let armed_by_one = reads_of(&database, []).deadline_owner_of(home, tail.anchor_cell()).unwrap();
    assert_eq!(armed_by_one.shard, ShardId(1), "shard 1 owns the place when it arms the deadline");

    // A split moves the place to shard 3: the same due resolves again at fire time and reaches the receiver.
    database.home.place(vec![tail_of_one()], ShardId(3), 1).await.unwrap();
    let after_split = reads_of(&database, []).deadline_owner_of(home, tail.anchor_cell()).unwrap();
    assert_eq!(after_split.shard, ShardId(3));
    assert_eq!(after_split.database, home, "a shard whose stream lives in home's log holds its slots in home's database");

    // A typed row of a table no placement declares lies at home: its deadline resolves to home whoever armed it.
    let row = rtdb_value::place::row_key(b"home", b"r1");
    let items = rtdb_value::id::TableRef::new("app", "items");
    assert_eq!(reads_of(&database, []).deadline_owner(home, &items, &row).unwrap().shard, ShardId::HOME);
}

#[tokio::test]
async fn a_database_of_one_shard_has_home_own_every_place_at_every_cut() {
    let database = Database::new();
    let reads = reads_of(&database, []);
    for cut in [Version(0), Version(7), Version(u64::MAX)] {
        assert_eq!(reads.owner_at(ONE.anchor_cell(), cut).unwrap().shard, ShardId::HOME);
        assert_eq!(reads.owner_at(Place::Home.anchor_cell(), cut).unwrap().epoch, None);
    }
}

#[tokio::test]
async fn two_phases_through_one_pinned_cut_see_one_snapshot_while_writes_land_in_between() {
    let database = Database::new();
    two_placed_shards(&database).await;
    let mut a = database.writer(ShardId(1), 1).await;
    let b = database.writer(ShardId(2), 1).await;
    let ten = Version(version(&a.transact(&[delete(b"ten", ONE)]).await[0]));
    let reads = reads_of(&database, [a.reader(), b.reader()]);
    let cut = reads.pin_cut_for(&BTreeSet::from([ONE, TWO]), ten).await.unwrap();
    assert_eq!(cut.version(), ten);
    assert_eq!(cut.shards().collect::<Vec<_>>(), vec![ShardId(1), ShardId(2)]);
    let phase = |cut: &PinnedCut| cut.parts().map(|part| (part.shard(), part.head().cut().basis.position())).collect::<Vec<_>>();
    let statistics = phase(&cut);
    assert!(a.reader().pinned() && b.reader().pinned(), "the cut holds each owning shard's retention");

    let later = Version(version(&a.transact(&[delete(b"later", ONE)]).await[0]));
    a.settle().await.unwrap();
    assert!(a.head().cut().basis.position() >= later.0, "the live shard moved on");
    assert_eq!(phase(&cut), statistics, "the scoring phase reads the statistics phase's snapshot");

    drop(cut);
    assert!(!a.reader().pinned() && !b.reader().pinned(), "the pins release when the cut drops");
}

#[tokio::test]
async fn a_pinned_cut_not_complete_in_time_is_refused_busy_incomplete_and_holds_nothing() {
    let database = Database::new();
    two_placed_shards(&database).await;
    let mut a = database.writer(ShardId(1), 1).await;
    let b = database.writer(ShardId(2), 1).await;
    let ten = Version(version(&a.transact(&[delete(b"ten", ONE)]).await[0]));
    let reads = reads_of(&database, [a.reader().with_patience(PENDING), b.reader().with_patience(PENDING)]);
    let error = reads.pin_cut(&BTreeSet::from([ShardId(1), ShardId(2)]), Version(ten.0 + 100)).await.err().unwrap();
    assert_eq!(error.code, rtdb_writer::errors::INCOMPLETE);
    assert!(!a.reader().pinned() && !b.reader().pinned(), "a refused cut releases its pins");
    let unrun = reads.pin_cut(&BTreeSet::from([ShardId(3)]), ten).await.err().unwrap();
    assert_eq!(unrun.code, rtdb_writer::errors::INCOMPLETE, "a shard no writer runs for here is Busy too");
}

#[tokio::test]
async fn at_one_shard_the_pinned_cut_is_home_s_single_reader() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let head = Version(version(&home.transact(&[delete(b"a", Place::Home)]).await[0]));
    let reads = reads_of(&database, [home.reader()]);
    let cut = reads.pin_cut_for(&BTreeSet::from([ONE, Place::Home]), head).await.unwrap();
    assert_eq!(cut.shards().collect::<Vec<_>>(), vec![ShardId::HOME]);
}
