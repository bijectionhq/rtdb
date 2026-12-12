//! Read-side shard needs (SHARD-v2 R49 certified cut, R62 cursor holds): the fixtures are guesses and unrun.

use std::{collections::BTreeSet, sync::atomic::{AtomicUsize, Ordering}};

use super::*;
use crate::CertifiedRounds;

fn reads_of(database: &Database, readers: impl IntoIterator<Item = ShardReader>) -> ShardReads {
    ShardReads {
        readers: readers.into_iter().map(|reader| (reader.shard(), reader)).collect(),
        placement: database.home.placement(),
        born: std::collections::BTreeMap::new(),
        certificate_logs: None,
        reaction_deadlines: None,
        family: crate::FamilyClosure::alone(),
    }
}

/// A shard's port that counts the certifications its reader asked home for, and yields while one runs so concurrent callers overlap.
struct Counting {
    port: Arc<dyn ShardPort>,
    certified: AtomicUsize,
}

#[async_trait::async_trait]
impl crate::OwnerPort for Counting {
    async fn grant(&self, ask: GrantAsk) -> Result<Granted> { self.port.grant(ask).await }
    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> { self.port.submit(batch).await }
    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        self.port.forwarded(shard, after, globals_after).await
    }
    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        self.port.stream_round(shard, epoch, home_epoch).await
    }
}

#[async_trait::async_trait]
impl ShardPort for Counting {
    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.port.completeness(shard, through).await }
    async fn certify_cut(&self) -> Result<Version> {
        self.certified.fetch_add(1, Ordering::SeqCst);
        tokio::task::yield_now().await;
        self.port.certify_cut().await
    }
}

/// A port that forwards everything but certification, which it leaves at the trait's refusal.
struct Mute(Arc<dyn ShardPort>);

#[async_trait::async_trait]
impl crate::OwnerPort for Mute {
    async fn grant(&self, ask: GrantAsk) -> Result<Granted> { self.0.grant(ask).await }
    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> { self.0.submit(batch).await }
    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        self.0.forwarded(shard, after, globals_after).await
    }
    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        self.0.stream_round(shard, epoch, home_epoch).await
    }
}

#[async_trait::async_trait]
impl ShardPort for Mute {
    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.0.completeness(shard, through).await }
}

async fn two_placed_shards(database: &Database) {
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
}

/// R49: a follower's cut at the certified version shows every decision acknowledged before the round, on every owner.
#[tokio::test]
async fn a_certified_cut_covers_every_decision_acknowledged_before_it_across_the_owners() {
    let database = Database::new();
    two_placed_shards(&database).await;
    let mut a = database.writer(ShardId(1), 1).await;
    let mut b = database.writer(ShardId(2), 1).await;
    let on_a = Version(version(&a.transact(&[delete(b"ten", ONE)]).await[0]));
    let on_b = Version(version(&b.transact(&[delete(b"eleven", TWO)]).await[0]));
    let reads = reads_of(&database, [a.reader(), b.reader()]);
    let rounds = CertifiedRounds::new();
    let cut = reads.pin_certified_cut(&rounds, &BTreeSet::from([ONE, TWO])).await.unwrap();
    assert!(cut.version() >= on_a.max(on_b), "the certified cut lies at or above every acknowledged decision");
    assert_eq!(cut.shards().collect::<Vec<_>>(), vec![ShardId(1), ShardId(2)], "the owners' parts are pinned at that exact cut");
    assert!(cut.parts().all(|part| part.version() == cut.version()));
}

/// R49: callers that arrive together share rounds: five callers cost home at most two certifications, never five.
#[tokio::test]
async fn callers_arriving_together_share_one_certification_round() {
    let database = Database::new();
    two_placed_shards(&database).await;
    let counting = Arc::new(Counting { port: database.port(ShardId(1)).await, certified: AtomicUsize::new(0) });
    let mut a = database.writer_on(ShardId(1), 1, Arc::clone(&counting) as Arc<dyn ShardPort>).await;
    let on_a = Version(version(&a.transact(&[delete(b"ten", ONE)]).await[0]));
    let reads = reads_of(&database, [a.reader()]);
    let rounds = CertifiedRounds::new();
    let answers = futures::future::join_all((0..5).map(|_| rounds.certify(&reads))).await;
    assert!(answers.iter().all(|answer| answer.as_ref().is_ok_and(|version| *version >= on_a)));
    assert!(counting.certified.load(Ordering::SeqCst) <= 2, "the callers shared the round that formed while the first ran");
}

/// R49: only the current home tenure certifies: a port that cannot reach home's tenure refuses, never answers a version.
#[tokio::test]
async fn a_port_that_cannot_reach_home_certifies_nothing() {
    let database = Database::new();
    two_placed_shards(&database).await;
    let a = database.writer_on(ShardId(1), 1, Arc::new(Mute(database.port(ShardId(1)).await)) as Arc<dyn ShardPort>).await;
    let reads = reads_of(&database, [a.reader()]);
    let refused = reads.certify().await.unwrap_err();
    assert_eq!(refused.code, rtdb_writer::errors::SHARD_UNSUPPORTED);
}

/// R62: a cursor hold clamps every owner's floor, the raise clamp and `collected_before` evidence alike, until its fixed deadline.
#[tokio::test]
async fn a_cursor_hold_clamps_every_shard_s_floor_and_ends_when_released() {
    use rtdb_history::history_pin::CursorPinWindow;
    use rtdb_value::timestamp::Timestamp;
    let database = Database::new();
    two_placed_shards(&database).await;
    let window = CursorPinWindow { warn_at: Timestamp(i64::MAX - 10), expires: Timestamp(i64::MAX) };
    database.home.hold_cursor("feed", Version(3), Version(7), window).unwrap();
    for shard in [ShardId::HOME, ShardId(1), ShardId(2)] {
        assert_eq!(database.home.read_floor(shard), Some(Version(7)), "the hold covers shard {}", shard.0);
        assert_eq!(database.home.read_floors().get(&shard), Some(&Version(7)));
    }
    assert_eq!(database.home.advance_cursor("feed", Version(3), Version(9)).unwrap(), Version(9));
    assert_eq!(database.home.advance_cursor("feed", Version(3), Version(8)).unwrap(), Version(9), "the cut only moves up");
    assert_eq!(database.home.cursor_floor(), Some(Version(9)));
    assert!(matches!(database.home.cursor_standing("feed"), crate::Standing::Held));
    database.home.release_cursor("feed");
    assert_eq!(database.home.cursor_floor(), None);
    assert_eq!(database.home.advance_cursor("feed", Version(3), Version(10)).unwrap_err().code.name, rtdb_writer::errors::CUT_RETIRED.name);
}

// ---- SHARD-v2 R62 (needs-placeset-cursor): a cursor pin is validated and covered across every owner before it is ordered ----

/// R62 remote-only cut validation and owner coverage (unrun; fixtures are guesses): a version only shard 1's stream holds is resolved
/// against the retained certified cut, its time is read from the owners' durable streams once home's ledger is lost, every owner is
/// held at the cut while the cover lives, and a position above every certified cut is refused.
#[tokio::test]
async fn a_cursor_cover_resolves_a_remote_only_version_across_the_owners_and_holds_each_until_it_drops() {
    let database = Database::new();
    two_placed_shards(&database).await;
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut a = database.writer(ShardId(1), 1).await;
    let mut b = database.writer(ShardId(2), 1).await;
    let on_a = Version(version(&a.transact(&[delete(b"ten", ONE)]).await[0]));
    a.catch_up().await.unwrap();
    b.catch_up().await.unwrap();
    home.catch_up().await.unwrap();
    let reads = reads_of(&database, [home.reader(), a.reader(), b.reader()]);
    let source = crate::SectionSource::new(
        Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&database.store), 1 << 20, rtdb_effects::system::monotonic())),
        rtdb_budget::memory::MemoryBudget::new(1 << 24));
    let ledger = database.home.cut_time(on_a);

    // Home's in-memory time ledger is lost: the time of the cut is the greatest the owners' durable streams record at it.
    database.home.forget_times();
    let cover = reads.cover_cursor(&database.home, &source, on_a).await.unwrap();
    assert!(cover.certified.is_some_and(|certified| certified >= on_a), "the version is resolved against the retained certified cut");
    if let Some(ledger) = ledger {
        assert_eq!(cover.time, Some(ledger), "the durable owner streams give the time home's ledger gave");
    }
    for shard in [ShardId::HOME, ShardId(1), ShardId(2)] {
        assert!(reads.readers.get(&shard).unwrap().pinned(), "shard {} is held at the cut while the cover lives", shard.0);
    }
    drop(cover);
    for shard in [ShardId::HOME, ShardId(1), ShardId(2)] {
        assert!(!reads.readers.get(&shard).unwrap().pinned(), "the cover releases every owner when it drops");
    }

    let beyond = reads.cover_cursor(&database.home, &source, Version(on_a.0 + 1_000_000)).await.err().expect("the cursor is beyond ordered coverage");
    assert_eq!(beyond.code.name, rtdb_fold_persisted::persisted::history::basis_retired().code.name, "no certified cut covers a position above it");
}
