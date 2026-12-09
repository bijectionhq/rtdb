//! Fresh reads at N > 1 (SHARD-v1 §4, V5): the O-M1 anomaly, the O-B1 race, and the single-shard base case.

use std::{sync::atomic::{AtomicBool, Ordering}, time::Duration};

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
    assert_eq!(error.code, SHARD_INCOMPLETE);
}

#[tokio::test]
async fn a_fenced_writer_answers_no_fresh_read_and_its_unwritten_grant_is_voided_for_completeness() {
    let database = Database::new();
    two_placed_shards(&database).await;
    let one = database.writer(ShardId(1), 1).await;
    let granted = database.port(ShardId(1)).await.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap().grants[0].version;
    assert!(!database.home.completeness(ShardId(1), granted).await.unwrap(), "the grant is neither written nor voided");
    database.home.fence(ShardId(1)).await.unwrap();
    assert!(database.home.completeness(ShardId(1), granted).await.unwrap(), "the fence voids the old epoch's grant (V5)");
    assert!(is_stale(&one.reader().fresh(None).await.unwrap_err()), "only a current (shard, epoch) answers (V9)");
}

/// An idle shard's marker frame (V5, SHARD-v1 §13 A7) is its stream's head, so its writer acknowledges it, and a fresh
/// read on the shard answers at once rather than waiting for a fold that never comes. The marker names no state, so no
/// version a client sees is its: the read answers at the last real version below it, a basis that is the marker's does too,
/// and a follower can prove every shard complete through what the read answers at.
#[tokio::test]
async fn a_fresh_read_on_an_idle_shard_that_covered_its_stream_with_a_marker_answers_below_the_marker() {
    let database = Database::new();
    two_placed_shards(&database).await;
    let mut a = database.writer(ShardId(1), 1).await;
    let mut b = database.writer(ShardId(2), 1).await;
    a.transact(&[delete(b"ten", ONE)]).await.remove(0).unwrap();
    assert!(b.mark_idle().await.unwrap(), "B lags A's write and covers its stream");
    let marker = database.home.stream_head(ShardId(2)).expect("B's stream holds its marker");
    assert!(database.home.is_marker(marker), "home knows the frame as an idle marker");
    let at = tokio::time::timeout(PENDING, b.reader().fresh(None)).await.expect("the read waits for nothing").unwrap();
    assert!(at < marker && !database.home.is_marker(at), "the read answers at a real version below the marker, not at it");
    let at_basis = tokio::time::timeout(PENDING, b.reader().fresh(Some(marker))).await.expect("the marker is covered").unwrap();
    assert_eq!(at_basis, at, "a basis that is the marker's answers at the last real version below it");
}

/// A fresh read across shards at a marker basis answers at or below the version every touched shard was checked
/// complete through (V5): a real frame a shard applies above the marker while the read waits is left out of the answer.
/// The answer is a real version, never the marker's, and every shard is complete through it.
#[tokio::test]
async fn a_fresh_read_across_shards_never_answers_above_the_version_it_checked_complete() {
    let database = Database::new();
    two_placed_shards(&database).await;
    let mut a = database.writer(ShardId(1), 1).await;
    let mut b = database.writer(ShardId(2), 1).await;
    let ten = Version(version(&a.transact(&[delete(b"ten", ONE)]).await[0]));
    assert!(b.mark_idle().await.unwrap(), "B lags A's write and covers its stream");
    let marker = database.home.stream_head(ShardId(2)).expect("B's stream holds its marker");
    let readers = [a.reader().clone(), b.reader().clone()];
    let read = fresh_across(&readers, Some(marker));
    // A writes a real frame above the marker while the read runs.
    let write = async { a.transact(&[delete(b"later", ONE)]).await };
    let (at, write) = tokio::join!(read, write);
    let (at, later) = (at.unwrap(), Version(version(&write[0])));
    assert!(at >= ten && !database.home.is_marker(at), "a real version at or above A's first write, never the marker's");
    assert!(at < marker || at == later, "above the marker only where the read had checked every shard through that frame");
    for shard in [ShardId(1), ShardId(2)] {
        assert!(database.home.completeness(shard, at).await.unwrap(), "every touched shard is complete through the answer");
    }
}

/// A reported time never exceeds what a follower can prove (SHARD-v1 §13 A7): the version every touched shard holds a
/// frame of its stream at or above, a marker's included, bounds it; and a basis that is a marker's maps to a real version.
#[tokio::test]
async fn a_reported_time_never_exceeds_what_a_follower_can_prove() {
    let database = Database::new();
    two_placed_shards(&database).await;
    let mut a = database.writer(ShardId(1), 1).await;
    let mut b = database.writer(ShardId(2), 1).await;
    let ten = Version(version(&a.transact(&[delete(b"ten", ONE)]).await[0]));
    let reads = crate::multi::shard::ShardReads {
        readers: std::collections::BTreeMap::from([(ShardId(1), a.reader().clone()), (ShardId(2), b.reader().clone())]),
        placement: Default::default(), born: Default::default(),
    };
    let both = std::collections::BTreeSet::from([ShardId(1), ShardId(2)]);
    assert!(reads.provable_through(&both) < ten, "B holds no frame at or above A's write: a follower cannot prove it complete through it");
    assert_eq!(reads.real_below(ten), ten, "a real version maps to itself");

    assert!(b.mark_idle().await.unwrap(), "B lags A's write and covers its stream");
    let marker = database.home.stream_head(ShardId(2)).expect("B's stream holds its marker");
    assert!(reads.provable_through(&both) >= ten, "B's marker lets a follower prove it complete through A's write");
    let below = reads.real_below(marker);
    assert!(below < marker && !database.home.is_marker(below), "a marker maps down to a version no marker holds");
}
