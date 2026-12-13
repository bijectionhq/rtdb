pub(crate) mod model;
pub(crate) mod writer;

use crate::HeadPlacement as _;
use rtdb_unit_store::unit_store::UnitStore;
use std::sync::Arc;

use {rtdb_value::coord::SpaceId, rtdb_budget::memory::MemoryBudget};
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_shard_proof::record::{PlacedRecord as Record, ShardRecord};
use rtdb_fold_persisted::{
    catalog::{Limits, PageCache, UnpublishedBudget, write_census_snapshot},
    head::HeadState, history::DbHead, history::PlacedRange,
    sections::PersistedCensus,
};
use rtdb_keys::claims::{Claim, ClaimEvidence, ClaimVerifier};
use rtdb_value::coord::WriterEpoch;
use rtdb_history::frame_header::FrameStream;
use rtdb_tx::{
    system_time::TimeReq,
    transact::{CatalogEffect, Effects, Receipt, RowEffect, GuardedWrite, TransactState, Window},
};
use rtdb_value::{error::{Anomaly, Result}, id::{EntityId, Place, TableRef}, coord::Version, timestamp::Timestamp};

use crate::*;

mod bounds;
mod cross;
mod coverage;
mod executor;
mod expiring;
mod failover;
mod first_split;
mod family_reads;
mod gate;
mod group;
mod indexed;
mod lost_global;
mod mixed_legs;
mod needs_reads;
mod owed_xshard;
mod owner_segments;
mod owner_erase;
mod placed;
mod quota;
mod reactions;
mod reads;
mod named_floors;
mod reservations;
mod scope_jobs;
mod rowlife;
mod remote;
mod remote_peers;
mod remote_staging;
mod handed;
mod issued;
mod remote_flush;
mod remote_topology;
mod seated;
mod seated_adopt;
mod seated_trim;
mod slices;
mod stage2;
mod stage2b;
mod stage_leases;
mod tenure_fences;
mod staged;
mod sweep;
mod system;
mod topology;
mod x9_live;

const HOME_EPOCH: WriterEpoch = WriterEpoch(7);

const NO_CLAIMS: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb/claim", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
const TEST_LOST: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.shard-test/lost", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));
const TEST_LOST_FAULT: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.shard-test/lost", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const TEST_LOST_APPEND: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb/test-lost", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));
const TEST_UNREADABLE: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb/test-unreadable", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));

struct NoClaims;

impl ClaimVerifier for NoClaims {
    fn verify(&self, _: &Claim) -> Result<ClaimEvidence> {
        Err(Anomaly::from_code(NO_CLAIMS, "No claims in this test"))
    }
}

/// The decision-clock substitution never runs a shard's granted time backwards. When an ask carries no floor
/// (`Timestamp::MIN`), `Home::grant_for` and `Home::grant_xact_for` use the keepers' witnessed upper bound as its floor.
/// The sequencer's `max(last + 1, ...)` keeps every grant's time above the last one, even when the witnessed upper bound
/// falls below the last grant.
#[tokio::test]
async fn a_witnessed_floor_below_the_last_grant_never_runs_granted_time_backwards() {
    use std::sync::atomic::{AtomicI64, Ordering};
    let upper = Arc::new(AtomicI64::new(50_000));
    let seen = Arc::clone(&upper);
    let log = Arc::new(MemoryHomeLog::witnessed_by(logkeeper_contract::Lsn(1), Arc::new(move || Timestamp(seen.load(Ordering::SeqCst)))));
    let home = Home::new(Arc::clone(&log) as Arc<dyn HomeLog>, rtdb_history::frame_header::FrameCoordinates::default(), HOME_EPOCH, Version(0),
        DbHead::genesis([1; 16]));
    let database = Database::over(home, log);
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let unfloored = Ask { floor: Timestamp::MIN, time: TimeReq::Observed(Timestamp::MIN.0), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false };
    let unfloored_ask = |shard: ShardId, epoch: u64| GrantAsk { asks: vec![unfloored], ..ask(shard, epoch, HOME_EPOCH) };
    let time = |grant: &ShardGrant| grant.time.expect("a granted time");

    let first = database.home.grant(unfloored_ask(ShardId(1), 1)).await.unwrap().grants[0];
    assert!(time(&first) >= Timestamp(50_000), "an unfloored ask is floored at the keepers' witnessed upper bound");

    // The witnessed upper bound falls below the last grant's time.
    upper.store(10_000, Ordering::SeqCst);
    let second = database.home.grant(unfloored_ask(ShardId::HOME, HOME_EPOCH.0)).await.unwrap().grants[0];
    assert!(second.version > first.version);
    assert!(time(&second) > time(&first), "a lower witnessed bound never runs granted time backwards");
    let third = database.home.grant(unfloored_ask(ShardId(1), 1)).await.unwrap().grants[0];
    assert!(time(&third) > time(&second), "on any shard");

    upper.store(1, Ordering::SeqCst);
    let slot = database.home.grant_xact(XactAsk { guards: std::collections::BTreeSet::new(), vector_seen: 0, span: None, joined: Vec::new(),
        shard: ShardId(1), epoch: 1, home_epoch: HOME_EPOCH, globals_through: Version(0), applied_through: Version(0),
        ask: unfloored, transaction: [9; 32],
        participants: std::collections::BTreeSet::from([ShardId::HOME, ShardId(1)]),
        scoped: None,
    }).await.unwrap().grants[0];
    assert!(slot.version > third.version);
    assert!(time(&slot) > time(&third), "nor through a cross-shard transaction's grant");
}

/// A database of N shards over in-memory logs (SHARD-v2 §2): home's log holds home's stream alone, and each shard other
/// than home writes its own in-memory database, born when its writer first asks for its port.
struct Database {
    home: Arc<Home>,
    /// Home's log.
    log: Arc<MemoryHomeLog>,
    store: Arc<UnitStore>,
    /// The shards' own databases.
    databases: Arc<MemoryShardDatabases>,
    /// The port of each shard other than home that wrote already.
    ports: std::sync::Mutex<std::collections::BTreeMap<ShardId, Arc<OwnLogPort>>>,
}

async fn fixture_registration(
    store: &UnitStore, database: uuid::Uuid, through: u64, digest: [u8; 32],
) -> rtdb_fold_persisted::durable_roots::retained::RegisteredRetainedRoot {
    use rtdb_fold_persisted::durable_roots::retained::RegisteredRetainedRoot;
    rtdb_unit_store::reclaim_ledger::CollectionRecords::new(store)
        .write_root_register(database, HOME_EPOCH.0, [(through, digest)], None).await.unwrap();
    RegisteredRetainedRoot::require(store, database, Lsn(through), digest).await.unwrap()
}

/// The id of the own database of `shard` in a [`Database`].
/// The root of `shard` that `home`'s root of roots lists: what a merge composes from (SHARD-v2 R60 P1 §3, M0).
fn listed_root(home: &ShardWriter, shard: ShardId) -> Option<rtdb_fold_persisted::catalog::ShardRoot> {
    home.head().catalog().shard_roots().iter().find(|root| root.shard == shard).cloned()
}

fn shard_database(shard: ShardId) -> uuid::Uuid { uuid::Uuid::from_u128(0x7_0000 + u128::from(shard.0)) }

impl Database {
    fn new() -> Self {
        let (home, log) = in_memory_home(HOME_EPOCH, DbHead::genesis([1; 16]));
        Self::over(home, log)
    }

    /// A database whose home is `home` over `log`, with no shard database yet.
    fn over(home: Arc<Home>, log: Arc<MemoryHomeLog>) -> Self {
        Self {
            home, log, store: rtdb_unit_store::memory::writer(), databases: Arc::new(MemoryShardDatabases::new()),
            ports: std::sync::Mutex::new(std::collections::BTreeMap::new()),
        }
    }

    /// The port of `shard`: home's own for home, and for any other shard its port over its own in-memory database, which
    /// home creates on the first call (`Prepare`, a version lease, `Stream`) once `shard` is placed.
    async fn port(&self, shard: ShardId) -> Arc<dyn ShardPort> {
        if shard == ShardId::HOME {
            return Arc::clone(&self.home) as Arc<dyn ShardPort>;
        }
        if let Some(port) = self.ports.lock().unwrap_or_else(|error| error.into_inner()).get(&shard) {
            return Arc::clone(port) as Arc<dyn ShardPort>;
        }
        let port = Arc::new(crate::multi::own::own_log::stream_to_own(
            &self.home, shard, Arc::clone(&self.databases) as Arc<dyn ShardDatabases>, shard_database(shard), 16, None,
        ).await.unwrap());
        self.ports.lock().unwrap_or_else(|error| error.into_inner()).insert(shard, Arc::clone(&port));
        port as Arc<dyn ShardPort>
    }

    /// The port of `shard`, which is not home, as its own-log port ([`Database::port`] creates it on the first call).
    async fn own_port(&self, shard: ShardId) -> Arc<OwnLogPort> {
        self.port(shard).await;
        Arc::clone(self.ports.lock().unwrap_or_else(|error| error.into_inner()).get(&shard).expect("a port of a shard other than home"))
    }

    /// Every frame `shard`'s own database holds, at its log position; empty before the shard's first port.
    fn own_frames(&self, shard: ShardId) -> Vec<(logkeeper_contract::Lsn, LoggedFrame)> {
        self.databases.frames(shard_database(shard)).unwrap_or_default()
    }

    /// A database whose home log's keepers witness every append at `witness`.
    fn witnessed(witness: i64) -> Self {
        let log = Arc::new(MemoryHomeLog::witnessed_by(logkeeper_contract::Lsn(1), Arc::new(move || Timestamp(witness))));
        let home = Home::new(Arc::clone(&log) as Arc<dyn HomeLog>, rtdb_history::frame_header::FrameCoordinates::default(), HOME_EPOCH, Version(0),
            DbHead::genesis([1; 16]));
        Self::over(home, log)
    }

    /// Persists an empty census fold at `cap` for every shard in `shards` so test-constructed global records validate.
    async fn persist_empty_census(&self, cap: Timestamp, shards: &[ShardId]) -> Vec<PersistedCensus> {
        let mut census = rtdb_fold_persisted::census::CensusFold::empty(rtdb_format::census::CensusRegister::ungrouped());
        census.advance(cap).unwrap();
        let keys = rtdb_keys::memory::lineage_keys();
        let (digest, _) = write_census_snapshot(
            uuid::Uuid::from_bytes([1; 16]), &census, keys.object_names(), &self.store,
        ).await.unwrap();
        shards.iter().map(|&shard| PersistedCensus { shard, digest }).collect()
    }

    /// A writer for `shard` under `epoch`, over an empty head, caught up on what home forwards it, appending through
    /// [`Database::port`].
    async fn writer(&self, shard: ShardId, epoch: u64) -> ShardWriter {
        let port = self.port(shard).await;
        self.writer_on(shard, epoch, port).await
    }

    /// A writer for `shard` under `epoch` whose ordering time comes from home's witness (as in production).
    async fn writer_witnessed(&self, shard: ShardId, epoch: u64) -> ShardWriter {
        let port = self.port(shard).await;
        self.writer_with_clock(shard, epoch, port, Arc::new(NoClaims), Timestamp::MIN).await
    }

    /// A writer for `shard` under `epoch` over an empty head, reaching home through `port`.
    async fn writer_on(&self, shard: ShardId, epoch: u64, port: Arc<dyn ShardPort>) -> ShardWriter {
        self.writer_claiming(shard, epoch, port, Arc::new(NoClaims)).await
    }

    /// A writer for `shard` under `epoch` over an empty head, reaching home through `port` and opening claims with
    /// `claims`.
    async fn writer_claiming(&self, shard: ShardId, epoch: u64, port: Arc<dyn ShardPort>, claims: Arc<dyn ClaimOpener>) -> ShardWriter {
        self.writer_with_clock(shard, epoch, port, claims, Timestamp(1_000)).await
    }

    async fn writer_with_clock(
        &self, shard: ShardId, epoch: u64, port: Arc<dyn ShardPort>, claims: Arc<dyn ClaimOpener>, clock_start: Timestamp,
    ) -> ShardWriter {
        let head = HeadState::empty(SpaceId([3; 32]), DbHead::genesis([1; 16]), &self.store, PageCache::new(MemoryBudget::new(1 << 20)),
            rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys());
        let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&self.store), 1 << 20, rtdb_effects::system::monotonic()));
        ShardWriter::open(ShardWriterParts {
            shard, epoch, home_epoch: HOME_EPOCH,
            durable: crate::write::receipt::placed_state(head, MemoryBudget::new(1 << 24)),
            unpublished: UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 }).unwrap(),
            buffers,
            port,
            claims,
            clock: Arc::new(move || clock_start),
            globals_through: Version(0),
            family: crate::FamilyClosure::alone(),
        }).await.unwrap()
    }
}

fn quarter(first: u8) -> PlaceRange {
    PlaceRange::Prefixes { start: [first, 0, 0, 0], end: first.checked_add(0x40).map(|end| [end, 0, 0, 0]) }
}

/// The top sixteenth of shard 1's quarter `0x40`, which a `Place` can give away and leave `ONE` with shard 1.
fn tail_of_one() -> PlaceRange {
    PlaceRange::Prefixes { start: [0x70, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }
}

fn delete(key: &[u8], anchor: Place) -> GuardedWrite {
    GuardedWrite {
        // An idempotency key holds 16 to 64 bytes: a fixed prefix keeps the tests' short names distinct and valid.
        key: [b"rtdb-shard-test/".as_slice(), key].concat(),
        require: Vec::new(),
        window: Window::default(),
        guards: Vec::new(),
        then: vec![RowEffect::Delete { table: TableRef::new("public", "docs"), ids: vec![EntityId::Binary(key.to_vec())], valid: None }].into(),
        otherwise: Effects::default(),
        requires: Vec::new(),
        adapter: None,
        request_digest: None,
        request_memory: None,
        anchor,
    }
}

const ONE: Place = Place::At([0x50, 0, 0, 0]);
const TWO: Place = Place::At([0x90, 0, 0, 0]);

fn version(receipt: &Result<Receipt>) -> u64 { receipt.as_ref().unwrap().basis.position() }

fn ask(shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> GrantAsk {
    GrantAsk {
        vector_seen: 0,
        shard, epoch, home_epoch, globals_through: Version(0), applied_through: Version(0),
        asks: vec![Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false }],
    }
}

#[tokio::test]
async fn two_shards_write_their_own_places_each_to_its_own_log() {
    let database = Database::new();
    let placed = database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    assert_eq!(placed.through, Version(1));
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = database.writer(ShardId(1), 1).await;
    assert_eq!(one.places(), vec![PlacedRange::Prefixes { start: 0x4000_0000, end: Some(0x8000_0000) }]);

    let first = one.transact(&[delete(b"a", ONE)]).await;
    let second = home.transact(&[delete(b"b", Place::Home)]).await;
    assert!(version(&first[0]) > placed.through.0 && version(&second[0]) > version(&first[0]), "one version line across both logs");

    // Concurrent batches of both shards: each appends to its own log, and neither is refused for the other's versions.
    let (left_batch, right_batch) = ([delete(b"c", ONE), delete(b"d", ONE)], [delete(b"e", Place::Home)]);
    let (left, right) = tokio::join!(one.transact(&left_batch), home.transact(&right_batch));
    let mut versions: Vec<u64> = left.iter().chain(&right).map(version).collect();
    versions.sort_unstable();
    versions.dedup();
    assert_eq!(versions.len(), 3, "every committed transaction has a version of its own (V1)");

    let frames = database.log.frames();
    assert!(frames.iter().all(|(_, frame)| frame.coordinates.stream == FrameStream::Home), "home's log holds home's stream alone (V10)");
    let own = database.own_frames(ShardId(1));
    assert!(!own.is_empty());
    assert!(own.iter().all(|(_, frame)| matches!(frame.coordinates.stream,
        FrameStream::Shard { shard, epoch: 1, home_epoch: 7 } if shard.get() == 1)), "a shard's own log holds its stream alone");
    for log in [&frames, &own] {
        let mut last = None;
        for (lsn, frame) in log {
            let at = frame.version(*lsn).unwrap();
            assert!(last.is_none_or(|previous| at > previous), "each stream's versions increase through its log (V1)");
            last = Some(at);
        }
    }
    assert_eq!(one.head().cut().basis.position(), left.iter().map(version).max().unwrap());
}

/// Submits one frame of `shard`'s stream at `version`.
async fn submit_one(home: &Home, shard: ShardId, epoch: u64, version: Version) -> Result<Option<Bound>> {
    home.submit(FrameBatch { terms: Default::default(),
        shard, epoch, home_epoch: HOME_EPOCH, released: Vec::new(), frames: vec![ShardFrame::record(version, Record::Beacon)],
    }).await
}

#[tokio::test]
async fn home_s_log_refuses_a_batch_of_another_shard_and_appends_nothing() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let granted = database.home.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap().grants[0].version;
    let before = database.log.frames().len();
    let refused = submit_one(&database.home, ShardId(1), 1, granted).await.unwrap_err();
    assert!(is_stale(&refused), "a shard other than home appends to its own database (V10)");
    assert_eq!(database.log.frames().len(), before, "a refused batch appends nothing");

    // Home's own frame granted early and appended late lands above its version.
    let slow = database.home.grant(ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH)).await.unwrap().grants[0].version;
    let fast = database.home.grant(ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH)).await.unwrap().grants[0].version;
    let landed_fast = submit_one(&database.home, ShardId::HOME, HOME_EPOCH.0, fast).await.unwrap().unwrap();
    let landed_slow = submit_one(&database.home, ShardId::HOME, HOME_EPOCH.0, slow);
    // `slow` is below home's last version: its own regression is refused (V1).
    assert!(is_stale(&landed_slow.await.unwrap_err()));
    assert_eq!(landed_fast.through, fast);
}

#[tokio::test]
async fn a_frame_not_above_its_own_stream_s_last_version_is_refused_stale_and_appends_nothing() {
    let database = Database::new();
    let mut two = ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH);
    two.asks.push(two.asks[0]);
    let granted = database.home.grant(two).await.unwrap();
    let (low, high) = (granted.grants[0].version, granted.grants[1].version);
    assert!(low < high);

    submit_one(&database.home, ShardId::HOME, HOME_EPOCH.0, high).await.unwrap().unwrap();
    let before = database.log.frames().len();
    let refused = submit_one(&database.home, ShardId::HOME, HOME_EPOCH.0, low).await.unwrap_err();
    assert!(is_stale(&refused), "home's own regression (V1)");
    assert_eq!(database.log.frames().len(), before, "a refused batch appends nothing");
    assert_eq!(database.home.stream_head(ShardId::HOME), Some(high));
}

#[tokio::test]
async fn home_s_own_frame_above_a_begun_global_record_waits_for_it_and_home_s_stream_stays_in_order() {
    let database = Database::new();
    let split = Record::Shard(ShardRecord::Place { places: vec![quarter(0x40)], shard: ShardId(1), epoch: 1, seat: None });
    let pending = database.home.begin_placement(split).await.unwrap();
    let global = pending.version();
    let own = database.home.grant(ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH)).await.unwrap().grants[0].version;
    assert!(own > global, "home speculates past its own global record (V6)");
    let mut waiting = Box::pin(submit_one(&database.home, ShardId::HOME, HOME_EPOCH.0, own));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    assert!(database.log.frames().is_empty());
    pending.commit().await.unwrap();
    assert_eq!(waiting.await.unwrap().unwrap().through, own);

    // A begun record dropped unwritten is a hole, and lets the frame above it go on.
    let dropped = database.home.begin_global(Record::Beacon).unwrap();
    let after = database.home.grant(ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH)).await.unwrap().grants[0].version;
    let mut waiting = Box::pin(submit_one(&database.home, ShardId::HOME, HOME_EPOCH.0, after));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    drop(dropped);
    assert_eq!(waiting.await.unwrap().unwrap().through, after);
    let versions: Vec<_> = database.log.frames().iter().map(|(lsn, frame)| frame.version(*lsn).unwrap()).collect();
    assert_eq!(versions, vec![global, own, after]);
}

#[tokio::test]
async fn a_fenced_epoch_is_refused_stale_and_its_successor_takes_over() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut old = database.writer(ShardId(1), 1).await;
    let written = version(&old.transact(&[delete(b"a", ONE)]).await[0]);

    database.home.bar_owner_epoch(ShardId(1), 1).await.unwrap();
    assert_eq!(database.home.fence(ShardId(1), 1, None).await.unwrap(), 2);
    assert_eq!(database.home.route(ONE).epoch, Some(2));
    let refused = old.transact(&[delete(b"b", ONE)]).await;
    assert!(is_stale(refused[0].as_ref().unwrap_err()), "the old epoch's grant is refused for good once it sees the fence");
    assert!(old.fenced());

    let late = FrameBatch { terms: Default::default(),
        shard: ShardId(1), epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(),
        frames: vec![ShardFrame::record(Version(99), Record::Beacon)],
    };
    assert!(is_stale(&database.home.submit(late).await.unwrap_err()), "home refuses an old epoch's frame");
    assert!(is_stale(&database.home.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap_err()));
    assert!(is_stale(&database.home.grant(ask(ShardId(1), 2, WriterEpoch(6))).await.unwrap_err()), "and another home epoch's");

    let mut successor = database.writer(ShardId(1), 2).await;
    assert_eq!(successor.head().cut().basis.position(), written, "the successor applies its stream's committed frames");
    let taken = successor.transact(&[delete(b"b", ONE)]).await;
    assert!(version(&taken[0]) > written);
}

#[tokio::test]
async fn a_shard_s_grant_waits_on_an_uncommitted_global_record_and_applies_it_first() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();

    let split = Record::Shard(ShardRecord::Place { places: vec![tail_of_one()], shard: ShardId(2), epoch: 1, seat: None });
    let pending = database.home.begin_placement(split).await.unwrap();
    let global = pending.version();
    let mut gated_ask = ask(ShardId(1), 1, HOME_EPOCH);
    gated_ask.globals_through = Version(1);
    let mut gated = Box::pin(database.home.grant(gated_ask));
    assert!(futures::poll!(gated.as_mut()).is_pending(), "V6′: no grant to shard 1, the giving shard, passes the uncommitted Place");

    // Home speculates past its own global record.
    let own = database.home.grant(ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH)).await.unwrap();
    assert!(own.grants[0].version > global);
    let release = FrameBatch { terms: Default::default(),
        shard: ShardId::HOME, epoch: HOME_EPOCH.0, home_epoch: HOME_EPOCH, frames: Vec::new(), released: vec![own.grants[0].version],
    };
    assert_eq!(database.home.submit(release).await.unwrap(), None);
    assert!(futures::poll!(gated.as_mut()).is_pending());

    pending.commit().await.unwrap();
    let granted = gated.await.unwrap();
    assert!(granted.grants[0].version > global);
    assert_eq!(granted.globals.iter().map(|global| global.version).collect::<Vec<_>>(), vec![global], "it ships the record");

    // The writer, opened over its own database now, applies the shipped Place before deciding at a later version.
    let mut one = database.writer(ShardId(1), 1).await;
    one.transact(&[delete(b"a", ONE)]).await.into_iter().for_each(|reply| { reply.unwrap(); });
    assert_eq!(one.head().meta.shard_placement().owner(Place::At([0x75, 0, 0, 0]).anchor_cell()).shard, ShardId(2));
    assert!(one.head().meta.shard_placement().version() >= global.0, "it applied the Place, and every global record after it");
}

#[tokio::test]
async fn work_for_a_place_another_shard_owns_is_moved() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = database.writer(ShardId(1), 1).await;
    assert_eq!(database.home.route(ONE).shard, ShardId(1));
    assert_eq!(database.home.route(TWO).shard, ShardId::HOME);

    let refused = one.transact(&[delete(b"a", TWO)]).await;
    let error = refused[0].as_ref().unwrap_err();
    assert_eq!(error.code, crate::errors::SHARD_MOVED);
    assert_eq!(error.context.get("shard"), Some(&0u32.into()));
    assert!(error.context.get("placement").is_some());

    let refused = home.transact(&[delete(b"b", ONE)]).await;
    let error = refused[0].as_ref().unwrap_err();
    assert_eq!(error.code, crate::errors::SHARD_MOVED);
    assert_eq!(error.context.get("shard"), Some(&1u32.into()));
    home.transact(&[delete(b"c", TWO)]).await.into_iter().for_each(|reply| { reply.unwrap(); });
}

#[tokio::test]
async fn a_home_only_write_anchored_at_another_shard_s_place_is_refused_definitely_at_home() {
    use rtdb_tx::transact::Declaration;
    use rtdb_value::id::PlacementClass;

    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let declare = GuardedWrite {
        then: vec![CatalogEffect::Declare { table: TableRef::new("public", "orders"), change: Declaration::Place(PlacementClass::PlaceBy { column: "_id".into() }) }].into(),
        ..delete(b"declare", ONE)
    };
    let refused = home.transact(&[declare]).await;
    let error = refused[0].as_ref().unwrap_err();
    assert_eq!(error.code, crate::errors::SHARD_HOME_ONLY_ANCHOR_ELSEWHERE, "first attempt: not Moved, which would bounce home, owner, home");
    assert!(is_definite(error), "it is admitted nowhere, now or later");
    assert_eq!(error.context.get("shard"), Some(&1u32.into()));
}

#[tokio::test]
async fn a_shard_writer_refuses_a_placed_row_another_shard_owns_whatever_its_anchor() {
    use rtdb_tx::transact::{Declaration, Row};
    use rtdb_value::id::PlacementClass;

    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let orders = TableRef::new("public", "orders");
    let class = PlacementClass::PlaceBy { column: "_id".into() };
    let declare = GuardedWrite {
        then: vec![CatalogEffect::Declare { table: orders.clone(), change: Declaration::Place(class.clone()) }].into(), ..delete(b"declare", Place::Home)
    };
    home.transact(&[declare]).await.remove(0).unwrap();
    let (away, own) = {
        let head = home.head();
        let owner = |id: i64| head.meta.shard_placement().owner(head.snapshot().lineage_keys().place_of(&class, &EntityId::Integer(id)).anchor_cell()).shard;
        ((0..).find(|id| owner(*id) == ShardId(1)).unwrap(), (0..).find(|id| owner(*id) == ShardId::HOME).unwrap())
    };
    let put = |key: &[u8], ids: &[i64]| GuardedWrite {
        then: vec![RowEffect::Put {
            table: orders.clone(), if_absent: false,
            rows: ids.iter().map(|id| Row {
                id: EntityId::Integer(*id), valid: None, cells: Default::default(),
            }).collect(),
        }].into(),
        ..delete(key, Place::Home)
    };

    let refused = home.transact(&[put(b"away", &[own, away]), put(b"own", &[own])]).await;
    let error = refused[0].as_ref().unwrap_err();
    assert_eq!(error.code, crate::errors::SHARD_MISROUTED, "the anchor at Home does not vouch for a row at shard 1's place");
    assert_eq!(error.context.get("shard"), Some(&1u32.into()));
    assert!(refused[1].is_ok(), "the refusal is the misrouted request's alone: {:?}", refused[1]);
    let delete_away = GuardedWrite {
        then: vec![RowEffect::Delete { table: orders.clone(), ids: vec![EntityId::Integer(away)], valid: None }].into(), ..delete(b"delete", Place::Home)
    };
    assert_eq!(home.transact(&[delete_away]).await[0].as_ref().unwrap_err().code, crate::errors::SHARD_MISROUTED,
        "a delete by _id of a table placed by _id lies at its id's place");
}

#[tokio::test]
async fn home_forwards_each_shard_its_own_frames_and_the_global_records_only() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = database.writer(ShardId(1), 1).await;
    let ordinary = version(&home.transact(&[delete(b"a", Place::Home)]).await[0]);
    let first = version(&one.transact(&[delete(b"b", ONE)]).await[0]);

    let to_one = database.home.forwarded(ShardId(1), Version(0), Version(0)).await.unwrap();
    assert_eq!(to_one.frames.iter().map(|frame| frame.version.0).collect::<Vec<_>>(), vec![first]);
    let versions: Vec<Version> = to_one.globals.iter().map(|global| global.version).collect();
    assert!(versions.windows(2).all(|pair| pair[0] < pair[1]) && versions.starts_with(&[Version(1), Version(2)]),
        "both Place records, then the records that gave the shards their databases");
    assert!(to_one.globals.iter().all(|global| matches!(global.record,
        Record::Shard(ShardRecord::Place { .. } | ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::Mark { .. }))));

    let mut two = database.writer(ShardId(2), 1).await;
    let second = version(&two.transact(&[delete(b"c", TWO)]).await[0]);
    let to_two = database.home.forwarded(ShardId(2), Version(0), Version(0)).await.unwrap();
    assert_eq!(to_two.frames.iter().map(|frame| frame.version.0).collect::<Vec<_>>(), vec![second]);
    assert!(to_one.frames.iter().chain(&to_two.frames).all(|frame| frame.version.0 != ordinary), "never home's ordinary frames");
    let to_home = database.home.forwarded(ShardId::HOME, Version(0), Version(0)).await.unwrap();
    assert!(to_home.frames.iter().all(|frame| frame.version.0 != first && frame.version.0 != second), "never another shard's");

    // Nothing at or below what the shard applied is forwarded again.
    let after = database.home.forwarded(ShardId(1), Version(first), Version(0)).await.unwrap();
    assert!(after.frames.is_empty(), "nothing at or below what the shard applied");
}

fn timed(key: &[u8], anchor: Place, before: i64) -> GuardedWrite {
    GuardedWrite { window: Window { not_before: None, before: Some(Timestamp(before)), not_after: None }, ..delete(key, anchor) }
}

#[tokio::test]
async fn a_shard_s_timed_write_is_decided_at_ordering_by_its_grant_time() {
    use rtdb_tx::transaction_api::settlement::Outcome;

    for (witness, settles) in [(1_500, true), (2_500, false)] {
        let database = Database::witnessed(witness);
        database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
        let mut one = database.writer_witnessed(ShardId(1), 1).await;
        let replies = one.transact(&[timed(b"a", ONE, 2_000), delete(b"b", ONE)]).await;
        let receipt = replies[0].as_ref().unwrap();
        let v = receipt.basis.position();
        assert_eq!(matches!(receipt.outcome, Outcome::Refused { .. }), !settles, "witness {witness}: {receipt:?}");
        assert_eq!(version(&replies[1]), v + 1, "the next write follows in the same single-record sequence");

        let frames = database.own_frames(ShardId(1));
        let at = |version: u64| frames.iter().find(|(lsn, frame)| frame.version(*lsn).unwrap() == Version(version))
            .map(|(_, frame)| crate::owner::writer::holds_transaction(&frame.sections));
        assert_eq!(at(v), Some(true), "the single timed decision lies at v");
        assert_eq!(at(v + 1), Some(true), "the following decision lies at v + 1");
        assert_eq!(one.head().cut().basis.position(), v + 1);
        assert!(database.home.completeness(ShardId(1), Version(v + 1)).await.unwrap(), "no granted version is left unwritten");
    }
}

#[tokio::test]
async fn exact_before_fence_floors_an_owner_write_at_the_witnessed_lower_bound() {
    use std::sync::atomic::{AtomicI64, Ordering};
    use rtdb_tx::transaction_api::settlement::Outcome;

    let lower = Arc::new(AtomicI64::new(500));
    let database = windowed(&lower, 800);
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await;
    lower.store(4_000, Ordering::SeqCst);

    let receipt = one.transact(&[timed(b"owner-before", ONE, 4_001)]).await.remove(0).unwrap();
    assert_eq!(receipt.outcome, Outcome::Then);
    assert_eq!(receipt.system_time, Timestamp(4_000));

    let refused = one.transact(&[timed(b"owner-at", ONE, 4_001)]).await.remove(0).unwrap();
    assert_eq!(refused.system_time, Timestamp(4_001));
    assert!(matches!(refused.outcome, Outcome::Refused { error } if error.code == rtdb_tx::errors::WINDOW_EXPIRED));
}

#[tokio::test]
async fn a_timed_write_past_its_cutoff_leaves_no_version_unwritten() {
    let database = Database::witnessed(1_500);
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await;
    let replies = one.transact(&[timed(b"a", ONE, 500)]).await;
    assert!(replies[0].as_ref().is_ok_and(|receipt| matches!(receipt.outcome, rtdb_tx::transaction_api::settlement::Outcome::Refused { .. }))
        || replies[0].is_err(), "{:?}", replies[0]);
    assert!(database.home.complete_through(ShardId(1), Version(u64::MAX)), "no granted version is left unwritten");
}

/// Home's port losing the next submission of a batch: its frames before home sees them, or, with `ack`, home's answer
/// after it appended them. It reopens a stream as home does.
struct LoseBatch {
    port: Arc<dyn ShardPort>,
    ack: bool,
    armed: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl crate::OwnerPort for LoseBatch {
    async fn grant(&self, ask: GrantAsk) -> Result<Granted> { self.port.grant(ask).await }

    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> {
        if !batch.frames.is_empty() && self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
            if self.ack {
                self.port.submit(batch).await?;
            }
            return Err(Anomaly::from_code(TEST_LOST,
                "The batch's submission or its answer was lost"));
        }
        self.port.submit(batch).await
    }

    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        self.port.forwarded(shard, after, globals_after).await
    }

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        self.port.stream_round(shard, epoch, home_epoch).await
    }


    async fn reopen(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, owed: Vec<Version>) -> Result<Reopened> {
        self.port.reopen(shard, epoch, home_epoch, after, owed).await
    }
}

#[async_trait::async_trait]
impl ShardPort for LoseBatch {

    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.port.completeness(shard, through).await }
}

#[tokio::test]
async fn a_lost_batch_is_resolved_by_the_writer_itself_reading_its_own_log_back() {
    for ack in [false, true] {
        let database = Database::new();
        database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
        let port = Arc::new(LoseBatch { port: database.port(ShardId(1)).await, ack, armed: std::sync::atomic::AtomicBool::new(true) });
        let mut one = database.writer_on(ShardId(1), 1, port).await;
        let reader = one.reader();
        let replies = one.transact(&[delete(b"a", ONE), delete(b"b", ONE)]).await;
        for reply in &replies {
            match (ack, reply) {
                (true, Ok(receipt)) => assert!(receipt.basis.position() >= 2, "a landed request is answered by its receipt"),
                (false, Err(error)) => assert_eq!(error.code, TEST_LOST, "a request that did not land keeps the error"),
                (ack, reply) => panic!("ack {ack}: {reply:?}"),
            }
        }
        assert_eq!(database.home.route(ONE).epoch, Some(1), "ack {ack}: the takeover of the own database is the fence, the epoch stays");
        assert_eq!(one.epoch(), 1);
        assert!(!one.fenced());
        assert_eq!(reader.epoch(), 1);
        assert!(database.home.complete_through(ShardId(1), Version(u64::MAX)),
            "ack {ack}: from the takeover nothing of the lost batch can land, so none of its versions stays outstanding");
        let landed = database.own_frames(ShardId(1)).iter().filter(|(_, frame)| crate::owner::writer::holds_transaction(&frame.sections)).count();
        assert_eq!(landed, if ack { 2 } else { 0 }, "ack {ack}: the batch landed once or not at all");

        let next = one.transact(&[delete(b"c", ONE)]).await;
        assert!(next[0].is_ok(), "ack {ack}: the writer goes on under its new epoch: {next:?}");
    }
}

/// Home's port holding every submission of frames until `barrier`'s parties all submit: only writers that run at once
/// get past it. An idle writer's marker (SHARD-v1 §13 A7) passes straight through: it is no request's batch, and
/// holding it would let it take a writer's place at the barrier.
struct Together {
    port: Arc<dyn ShardPort>,
    barrier: Arc<tokio::sync::Barrier>,
}

#[async_trait::async_trait]
impl crate::OwnerPort for Together {
    async fn grant(&self, ask: GrantAsk) -> Result<Granted> { self.port.grant(ask).await }

    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> {
        if batch.frames.iter().any(|frame| !matches!(frame.record, Record::Beacon)) {
            self.barrier.wait().await;
        }
        self.port.submit(batch).await
    }

    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        self.port.forwarded(shard, after, globals_after).await
    }

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        self.port.stream_round(shard, epoch, home_epoch).await
    }
}

#[async_trait::async_trait]
impl ShardPort for Together {

    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.port.completeness(shard, through).await }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn four_shard_writers_run_as_their_own_tasks_each_appending_to_its_own_log() {
    use crate::{multi::actor::lane::{Job, Lane, Routes}, owner::reply::Reply};
    use crate::ShardRequest;
    use rtdb_value::id::PlacementClass;

    const ROUNDS: u8 = 8;
    let database = Database::new();
    for (shard, first) in [(1, 0x40), (2, 0x80), (3, 0xc0)] {
        database.home.place(vec![quarter(first)], ShardId(shard), 1).await.unwrap();
    }
    // Each shard deletes rows only it holds: `docs` is placed by `_id`, a global record every shard applies before its
    // first decision (V6). A row of a home table would make a shard read home at the version below its own (SHARD-v1
    // §13 A4) while home's batch waits at the barrier.
    let docs = TableRef::new("public", "docs");
    let class = PlacementClass::PlaceBy { column: "_id".into() };
    let barrier = Arc::new(tokio::sync::Barrier::new(4));
    let routes = Arc::new(Routes::new(Arc::clone(&database.home)));
    let trim = Arc::new(UnpublishedGate::new(Arc::clone(&database.home) as Arc<dyn ShardPort>, 1 << 40));
    let due = Arc::new(tokio::sync::Notify::new());
    let mut writers = Vec::new();
    for shard in 0..4 {
        let epoch = if shard == 0 { HOME_EPOCH.0 } else { 1 };
        writers.push(database.writer(ShardId(shard), epoch).await);
    }
    let declare = GuardedWrite {
        then: vec![CatalogEffect::Declare { table: docs.clone(), change: rtdb_tx::transact::Declaration::Place(class.clone()) }].into(),
        ..delete(b"declare", Place::Home)
    };
    writers[0].transact(&[declare]).await.remove(0).unwrap();
    // The ids each shard's rounds delete: the first `ROUNDS` whose place it owns.
    let ids: Vec<Vec<i64>> = {
        let head = writers[0].head();
        (0..4).map(|shard| (0..).filter(|id| {
            head.meta.shard_placement().owner(head.snapshot().lineage_keys().place_of(&class, &EntityId::Integer(*id)).anchor_cell()).shard == ShardId(shard)
        }).take(usize::from(ROUNDS)).collect()).collect()
    };
    let mut lanes = Vec::new();
    for (shard, mut writer) in writers.into_iter().enumerate() {
        let port = database.port(ShardId(u32::try_from(shard).unwrap())).await;
        writer.submit_through(Arc::new(Together { port, barrier: Arc::clone(&barrier) }));
        let queue = routes.open(ShardId(u32::try_from(shard).unwrap()));
        lanes.push(Lane::spawn(writer, queue, Arc::clone(&routes), Arc::clone(&trim), Arc::clone(&due), None));
    }
    let anchors = [Place::Home, ONE, TWO, Place::At([0xd0, 0, 0, 0])];
    let mut versions: Vec<Vec<u64>> = vec![Vec::new(); 4];
    for round in 0..ROUNDS {
        // One request per shard: a writer that waited on another's batch would never reach the barrier.
        let mut answers = Vec::new();
        for (shard, anchor) in anchors.iter().enumerate() {
            let (reply, answer) = tokio::sync::oneshot::channel();
            let request = GuardedWrite {
                then: vec![RowEffect::Delete { table: docs.clone(), ids: vec![EntityId::Integer(ids[shard][usize::from(round)])], valid: None }].into(),
                ..delete(&[u8::try_from(shard).unwrap(), round], *anchor)
            };
            routes.dispatch(Job { request: ShardRequest::Plain(request).into(), hops: 0, reply: Reply::Receipt(reply) });
            answers.push(answer);
        }
        let answered = tokio::time::timeout(std::time::Duration::from_secs(10), futures::future::join_all(answers)).await
            .expect("the four writers submit at once");
        for (shard, answer) in answered.into_iter().enumerate() {
            versions[shard].push(answer.unwrap().unwrap().basis.position());
        }
    }

    let mut all: Vec<u64> = versions.iter().flatten().copied().collect();
    all.sort_unstable();
    all.dedup();
    assert_eq!(all.len(), 4 * usize::from(ROUNDS), "every write has a version of its own (V1)");
    // An idle shard's marker (SHARD-v1 §13 A7) may land between the rounds; it is no request's frame.
    for shard in 0..4u32 {
        let log = if shard == 0 { database.log.frames() } else { database.own_frames(ShardId(shard)) };
        let mut last = None;
        let mut requests = 0;
        for (lsn, frame) in &log {
            let at = frame.version(*lsn).unwrap();
            assert!(last.is_none_or(|previous| at > previous), "shard {shard}: versions increase along its own log (V1)");
            last = Some(at);
            requests += usize::from(crate::owner::writer::holds_transaction(&frame.sections));
        }
        // Home's log also holds its declaration.
        assert_eq!(requests, usize::from(ROUNDS) + usize::from(shard == 0), "shard {shard} appended its own rounds to its own log");
    }
    for (shard, lane) in lanes.into_iter().enumerate() {
        let (writer, _) = lane.rest().await.unwrap();
        assert!(writer.applied_through().0 >= *versions[shard].iter().max().unwrap(), "shard {shard} wrote its own places");
    }
}

/// A verifier that opens every claim to `footprint`: its regions, or the whole database for `None`.
struct Footprint(Option<Vec<rtdb_value::claim::ClaimRegion>>);

impl ClaimVerifier for Footprint {
    fn verify(&self, _: &Claim) -> Result<ClaimEvidence> {
        Ok(ClaimEvidence {
            basis: rtdb_value::coord::Cut::new([1; 16], 0),
            footprint: self.0.clone().map_or_else(rtdb_value::claim::ClaimFootprint::default, rtdb_value::claim::ClaimFootprint::from_regions),
            binding: rtdb_keys::claims::ClaimBinding::default(),
        })
    }
}

fn claiming(key: &[u8], anchor: Place) -> GuardedWrite {
    GuardedWrite { guards: vec![rtdb_tx::transact::Guard::Unchanged(Claim::from_bytes(vec![7]))], ..delete(key, anchor) }
}

#[tokio::test]
async fn a_shard_refuses_a_claim_that_reaches_another_shard_s_places() {
    use rtdb_value::claim::ClaimRegion;

    // A database per footprint: each writer opens over an empty head, and home trims the `Place` once a writer of
    // shard 1 applied it, so a second fresh writer of the same database would never learn its places.
    async fn placed() -> Database {
        let database = Database::new();
        database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
        database
    }
    // `docs` is not placed: its rows lie at `Home`, which home owns.
    let home_row = ClaimRegion::Row { table: TableRef::new("public", "docs"), iid: rtdb_value::id::Iid([0x50; 16]) };
    for footprint in [None, Some(vec![home_row.clone()]), Some(vec![ClaimRegion::Table(TableRef::new("public", "docs"))])] {
        let database = placed().await;
        let port = database.port(ShardId(1)).await;
        let mut one = database.writer_claiming(ShardId(1), 1, port, Arc::new(Footprint(footprint.clone()))).await;
        let replies = one.transact(&[claiming(b"a", ONE)]).await;
        let error = replies[0].as_ref().unwrap_err();
        assert_eq!(error.code, crate::errors::SHARD_CROSS_SHARD, "{footprint:?}: {error:?}");
    }

    // Within home's own places the claim is verified as at N = 1: whatever the decision, it is not refused cross-shard.
    let database = placed().await;
    let port = database.port(ShardId::HOME).await;
    let mut home = database.writer_claiming(ShardId::HOME, HOME_EPOCH.0, port, Arc::new(Footprint(Some(vec![home_row])))).await;
    let replies = home.transact(&[claiming(b"b", Place::Home)]).await;
    assert!(replies[0].as_ref().err().is_none_or(|error| error.code != crate::errors::SHARD_CROSS_SHARD), "{:?}", replies[0]);
}

#[tokio::test]
async fn a_refused_batch_releases_its_versions_at_once() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let port = database.port(ShardId(1)).await;
    let granted = port.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap().grants[0].version;
    assert!(!database.home.complete_through(ShardId(1), granted), "a granted version is outstanding until written or released");

    let stale = FrameBatch { terms: Default::default(),
        shard: ShardId(1), epoch: 1, home_epoch: WriterEpoch(HOME_EPOCH.0 - 1), released: Vec::new(),
        frames: vec![ShardFrame::record(granted, Record::Beacon)],
    };
    assert!(is_stale(&port.submit(stale).await.unwrap_err()));
    assert!(database.home.complete_through(ShardId(1), granted), "a refused batch's versions are holes at once (V5)");
    assert!(database.home.completeness(ShardId(1), granted).await.unwrap());
}

#[tokio::test]
async fn home_refuses_at_its_append_a_batch_whose_decision_the_witnessed_lower_bound_shows_late() {
    let lower = Arc::new(std::sync::atomic::AtomicI64::new(1_000));
    let read = Arc::clone(&lower);
    let log = Arc::new(MemoryHomeLog::starting_at(logkeeper_contract::Lsn(1))
        .with_lower(Arc::new(move || Timestamp(read.load(std::sync::atomic::Ordering::SeqCst)))));
    let home = Home::new(Arc::clone(&log) as Arc<dyn HomeLog>, rtdb_history::frame_header::FrameCoordinates::default(), HOME_EPOCH, Version(0),
        DbHead::genesis([1; 16]));
    let batch = |version, admit_before| FrameBatch {
        shard: ShardId::HOME, epoch: HOME_EPOCH.0, home_epoch: HOME_EPOCH, released: Vec::new(),
        frames: vec![ShardFrame::record(version, Record::Beacon)], terms: AppendTerms { admit_before: Some(admit_before) },
    };

    let early = home.grant(ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH)).await.unwrap().grants[0].version;
    assert!(home.submit(batch(early, Timestamp(2_000))).await.unwrap().is_some(), "a decision due after the witnessed lower bound lands");

    lower.store(2_000, std::sync::atomic::Ordering::SeqCst);
    let late = home.grant(ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH)).await.unwrap().grants[0].version;
    let refused = home.submit(batch(late, Timestamp(2_000))).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::SHARD_LATE, "home refuses a batch past its admission deadline");
    assert!(is_definite(&refused), "nothing of it was appended, so its writer reopens nothing");
    assert!(home.complete_through(ShardId::HOME, late), "a refused batch's versions are holes at once (V5)");
    assert_eq!(home.stream_head(ShardId::HOME), Some(early));
}

/// A port that loses the first submission carrying frames before it reaches home: its outcome is unknown to the shard.
struct LoseFirst {
    port: Arc<dyn ShardPort>,
    armed: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl crate::OwnerPort for LoseFirst {
    async fn grant(&self, ask: GrantAsk) -> Result<Granted> { self.port.grant(ask).await }

    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> {
        if !batch.frames.is_empty() && self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
            return Err(Anomaly::from_code(TEST_LOST_FAULT, "The submission was lost on the way"));
        }
        self.port.submit(batch).await
    }

    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        self.port.forwarded(shard, after, globals_after).await
    }

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        self.port.stream_round(shard, epoch, home_epoch).await
    }


    async fn reopen(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, owed: Vec<Version>) -> Result<Reopened> {
        self.port.reopen(shard, epoch, home_epoch, after, owed).await
    }
}

#[async_trait::async_trait]
impl ShardPort for LoseFirst {

    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.port.completeness(shard, through).await }
}

#[tokio::test]
async fn a_lost_submission_keeps_its_versions_until_the_shard_s_next_frame() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let port = Arc::new(LoseFirst { port: database.port(ShardId(1)).await, armed: std::sync::atomic::AtomicBool::new(true) });
    let mut one = database.writer_on(ShardId(1), 1, port).await;
    let lost = one.transact(&[delete(b"a", ONE)]).await;
    assert_eq!(lost[0].as_ref().unwrap_err().code, TEST_LOST);
    assert!(!database.home.complete_through(ShardId(1), Version(u64::MAX)),
        "the lost submission may still land: its versions stay outstanding");

    let next = one.transact(&[delete(b"b", ONE)]).await;
    let written = version(&next[0]);
    assert!(database.home.complete_through(ShardId(1), Version(u64::MAX)),
        "the shard's next frame lands above the lost versions, which are holes from then on");
    assert_eq!(one.head().cut().basis.position(), written, "the writer caught up before deciding its next batch");
    assert_eq!(database.home.stream_head(ShardId(1)), Some(Version(written)));
}

/// The Marks of `database`'s home log, `(version of the frame, w, last_grant)`, in log order.
fn marks(database: &Database) -> Vec<(Version, u64, rtdb_shard_proof::record::LastGrant)> {
    database.log.frames().into_iter().filter_map(|(lsn, frame)| match &frame.record {
        Record::Shard(ShardRecord::Mark { w, last_grant, .. }) => Some((frame.version(lsn).unwrap(), *w, last_grant.clone())),
        _ => None,
    }).collect()
}

#[tokio::test]
async fn an_idle_shard_appends_no_marker_and_home_writes_a_mark_listing_its_last_grant_only_when_asked() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = database.writer(ShardId(1), 1).await;
    home.transact(&[delete(b"a", Place::Home)]).await.remove(0).unwrap();
    let written = Version(version(&one.transact(&[delete(b"b", ONE)]).await[0]));
    one.settle().await.unwrap();
    assert!(database.home.unaccounted(), "shard 1's grant is in no Mark yet");

    let frames = (database.log.frames().len(), database.own_frames(ShardId(1)).len());
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!((database.log.frames().len(), database.own_frames(ShardId(1)).len()), frames,
        "an idle database writes no Mark and no shard writes a marker: nothing is written while idle");

    let w = database.home.mark_through(written).await.unwrap();
    assert!(w >= written);
    let (_, newest_w, last_grant) = marks(&database).pop().unwrap();
    assert_eq!(newest_w, w.0);
    assert!(last_grant.grants().iter().any(|grant| grant.shard == ShardId(1) && grant.version == written.0 && grant.owed.is_none()),
        "the Mark lists shard 1 at the last version granted to it");
    assert!(!database.home.unaccounted(), "every grant is accounted for once the Mark lands");
    let written_marks = marks(&database).len();
    database.home.mark_through(written).await.unwrap();
    assert_eq!(marks(&database).len(), written_marks, "a Mark that covers the ask answers it: no second Mark");
}

#[tokio::test]
async fn the_mark_time_floor_is_the_last_timed_grant_and_survives_the_checkpoint() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await;
    let receipt = one.transact(&[delete(b"mark-time", ONE)]).await.remove(0).unwrap();
    let written = Version(receipt.basis.position());

    let w = database.home.mark_through(written).await.unwrap();
    let frames = database.log.stream_end(ShardId::HOME, Version(0)).await.unwrap();
    let live = Marks::read(&frames, None);
    assert_eq!(live.at(w).unwrap().time_floor, Some(receipt.system_time));

    let placement = database.home.placement();
    let checkpoint = crate::shard_placement::ShardPlacement::decode_placement(&placement.encode_placement().unwrap()).unwrap();
    let restored = MarkVector::of_placement(&checkpoint).unwrap();
    assert_eq!(restored.w, w);
    assert_eq!(restored.time_floor, Some(receipt.system_time));
}

#[tokio::test]
async fn an_epoch_free_read_at_a_durable_mark_appends_nothing() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let at = database.home.certified_cut().await.unwrap();
    let before = database.log.frames().len();
    let (a, b) = tokio::join!(
        database.home.mark(at, Some([1; 32])),
        database.home.mark(at, Some([2; 32])),
    );
    assert!(a.unwrap() >= at);
    assert!(b.unwrap() >= at);
    assert_eq!(database.log.frames().len(), before);
}

#[tokio::test]
async fn the_grant_backstop_marks_unaccounted_grants_while_a_registration_is_live() {
    let database = Database::new();
    database.home.set_mark_backstop(std::time::Duration::from_millis(20));
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await;
    one.transact(&[delete(b"a", ONE)]).await.remove(0).unwrap();
    assert!(database.home.unaccounted());
    let before = marks(&database).len();
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    assert_eq!(marks(&database).len(), before, "no registration is live: no backstop Mark");

    let attached = database.home.attach();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while database.home.unaccounted() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }).await.expect("the backstop accounts for the grant while a registration is live");
    let accounted = marks(&database).len();
    assert!(accounted > before);
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    assert_eq!(marks(&database).len(), accounted, "every grant is accounted for: the backstop writes nothing more");

    drop(attached);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    one.transact(&[delete(b"b", ONE)]).await.remove(0).unwrap();
    assert!(database.home.unaccounted());
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    assert_eq!(marks(&database).len(), accounted, "the registration ended: no backstop Mark");
}

#[tokio::test]
async fn the_first_mark_is_full_and_every_kth_after_it_is_full_and_the_rest_are_deltas() {
    use rtdb_shard_proof::record::LastGrant;
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await;
    for round in 0..(MARK_FULL_EVERY as usize * 2) {
        let key = [b'k', round as u8];
        let written = Version(version(&one.transact(&[delete(&key, ONE)]).await[0]));
        database.home.mark_through(written).await.unwrap();
    }
    let all = marks(&database);
    assert!(matches!(all[0].2, LastGrant::Full(_)), "the first Mark is full");
    let fulls: Vec<usize> = all.iter().enumerate().filter(|(_, mark)| matches!(mark.2, LastGrant::Full(_))).map(|(index, _)| index).collect();
    assert!(fulls.len() >= 2, "a later Mark is full again: {fulls:?}");
    assert!(fulls.windows(2).all(|pair| pair[1] - pair[0] <= MARK_FULL_EVERY as usize), "at most K Marks apart: {fulls:?}");
    assert!(all.iter().any(|mark| matches!(mark.2, LastGrant::Delta(_))), "the Marks between are deltas");
    let delta = all.iter().find(|mark| matches!(mark.2, LastGrant::Delta(_))).unwrap();
    assert!(delta.2.grants().iter().all(|grant| grant.shard != ShardId::HOME), "a delta lists the shards whose last grant changed");
}

/// The positions of `database`'s home log frames that admit the placement map's schema.
fn placement_admissions(database: &Database) -> Vec<usize> {
    use rtdb_value::schema::Schema;
    database.log.frames().iter().enumerate().filter(|(_, (_, frame))| {
        frame.sections.decode_section::<rtdb_history::admission::SchemaAdmitted>().unwrap().is_some_and(|admission| {
            admission.schemas().any(|(family, id)| family == crate::shard_placement::PlacementSnapshot::NAME && id == crate::shard_placement::PlacementSnapshot::ID)
        })
    }).map(|(index, _)| index).collect()
}

#[tokio::test]
async fn the_first_split_admits_the_placement_schema_once_before_the_first_mark() {
    let database = Database::new();
    assert!(placement_admissions(&database).is_empty(), "a database that never places admits nothing");
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let admitted = placement_admissions(&database);
    assert_eq!(admitted.len(), 1, "the first Place admits the placement schema once");
    let places = database.log.frames().iter().position(|(_, frame)| matches!(frame.record, Record::Shard(ShardRecord::Place { .. }))).unwrap();
    assert!(admitted[0] < places, "the admission precedes the first Place");

    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    assert_eq!(placement_admissions(&database), admitted, "a later Place admits nothing again");

    let written = database.home.grant(ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH)).await.unwrap().grants[0].version;
    submit_one(&database.home, ShardId::HOME, HOME_EPOCH.0, written).await.unwrap();
    database.home.mark_through(written).await.unwrap();
    let first_mark = database.log.frames().iter()
        .position(|(_, frame)| matches!(frame.record, Record::Shard(ShardRecord::Mark { .. }))).unwrap();
    assert!(admitted[0] < first_mark, "the admission lands before the first Mark is written");
    assert_eq!(placement_admissions(&database), admitted, "writing a Mark admits nothing");
}

#[tokio::test]
async fn a_shard_whose_submission_was_lost_settles_by_catching_up_and_appends_no_frame_for_it() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let port = Arc::new(LoseFirst { port: database.port(ShardId(1)).await, armed: std::sync::atomic::AtomicBool::new(true) });
    let mut one = database.writer_on(ShardId(1), 1, port).await;
    assert!(one.transact(&[delete(b"a", ONE)]).await[0].is_err());
    assert!(!database.home.complete_through(ShardId(1), Version(u64::MAX)));

    let frames = database.own_frames(ShardId(1)).len();
    one.settle().await.unwrap();
    assert_eq!(database.own_frames(ShardId(1)).len(), frames, "no marker frame closes the holes of a lost submission");
}

#[tokio::test]
async fn home_s_writer_appends_a_puncture_as_a_control_frame_of_its_own_stream() {
    use rtdb_fold_persisted::sections::Punctured;
    use rtdb_value::schema::{Framed, Schema};

    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let issuer = uuid::Uuid::from_bytes([9; 16]);
    let section = Framed::encode(&Punctured { issuer: issuer.into(), erase: Version(3) }).unwrap().into_untyped();
    home.append_control_sections(rtdb_history::Entry::new(vec![section]).unwrap()).await.unwrap();
    let (lsn, frame) = database.log.frames().last().cloned().unwrap();
    let logged: Punctured = frame.sections.section(<Punctured as Schema>::NAME).unwrap().decode().unwrap();
    assert_eq!(logged, Punctured { issuer: issuer.into(), erase: Version(3) });
    assert!(matches!(frame.coordinates.stream, FrameStream::Home), "home's puncture is a frame of home's own stream");
    assert_eq!(home.last_frame(), Some((frame.version(lsn).unwrap(), lsn)));
    assert!(database.home.complete_through(ShardId::HOME, frame.version(lsn).unwrap()));
}

/// R60 RE5(a) (unrun): a shard logs the K11 completions of an erase into its own head as one control frame, the version it
/// lands at becoming the purge frontier of every unit the erase closed, answers one mark per pass at that version, and owes a
/// root until one covers the frontier; with no pass it appends nothing.
#[tokio::test]
async fn a_shard_logs_purge_completions_into_its_head_at_the_version_they_land_and_owes_a_root_that_covers_them() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await;
    let (own, issuer) = (uuid::Uuid::from_bytes([4; 16]), uuid::Uuid::from_bytes([9; 16]));
    let units = std::collections::BTreeSet::from([[7u8; 32], [8u8; 32]]);
    let passes = std::collections::BTreeSet::from([[5u8; 16], [6u8; 16]]);
    let frames = database.own_frames(ShardId(1)).len();
    let marks = one.log_purge_completions(own, issuer, Version(3), units.clone(), &passes).await.unwrap();
    assert_eq!(database.own_frames(ShardId(1)).len(), frames + 1, "one control frame logs every pass");
    let at = marks[0].at;
    assert_eq!(marks.iter().map(|mark| mark.pass).collect::<std::collections::BTreeSet<_>>(), passes);
    assert!(marks.iter().all(|mark| mark.database == *own.as_bytes() && mark.at == at));
    assert_eq!(one.head().meta.purge_frontiers(), &std::collections::BTreeMap::from([([7u8; 32], at), ([8u8; 32], at)]));
    assert!(one.purge_root_owed(), "no root covers the logged completion yet");
    assert!(one.log_purge_completions(own, issuer, Version(3), units, &std::collections::BTreeSet::new()).await.unwrap().is_empty());
    assert_eq!(database.own_frames(ShardId(1)).len(), frames + 1, "no pass, no frame");
}

#[tokio::test]
async fn a_shard_writer_reads_a_row_at_its_iid_and_refuses_a_row_another_shard_owns() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    home.transact(&[delete(b"a", Place::Home)]).await.remove(0).unwrap();
    let docs = TableRef::new("public", "docs");
    let id = EntityId::Binary(b"a".to_vec());
    let memory = MemoryBudget::new(1 << 20);
    let events = home.read_point(&docs, &id, None, &memory).await.unwrap();
    assert!(matches!(events.first().map(|event| &event.operation), Some(rtdb_format::event::StoredOperation::Delete)), "{events:?}");
    let one = database.writer(ShardId(1), 1).await;
    assert_eq!(one.read_point(&docs, &id, None, &memory).await.unwrap_err().code, crate::errors::SHARD_MOVED,
        "a home table's row lies at Home, which home owns");
}

#[tokio::test]
async fn a_reseated_home_resumes_above_the_log_s_maximum_version_and_time_and_ships_its_global_records() {
    let database = Database::new();
    let placed = database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await;
    let written = one.transact(&[delete(b"a", ONE)]).await.remove(0).unwrap();

    let reseated = reseat_in_memory_home(&database.home, &database.log, DbHead::genesis([1; 16])).unwrap();
    assert_eq!(reseated.home_epoch(), WriterEpoch(HOME_EPOCH.0 + 1), "a reseated home runs under the next home epoch");
    assert_eq!(reseated.route(ONE), database.home.route(ONE), "the placement map its log's Place records leave");
    assert!(is_stale(&reseated.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap_err()), "the old home's epoch is refused");

    // A shard whose clock lags the log's last time is still granted a later time and a later version (V1), once its
    // beacon closed the old lease.
    let port = database.own_port(ShardId(1)).await;
    port.follow(Arc::clone(&reseated)).await.unwrap();
    reseated.beacon().await.unwrap();
    let mut lagging = ask(ShardId(1), 1, reseated.home_epoch());
    lagging.asks[0].floor = Timestamp(1);
    lagging.asks[0].time = TimeReq::Observed(1);
    let granted = port.grant(lagging).await.unwrap();
    assert!(granted.grants[0].version.0 > written.basis.position());
    assert!(granted.grants[0].time.unwrap() > written.system_time, "home resumes above the log's maximum time (SHARD-v1 §5)");
    assert!(granted.globals.iter().any(|global| global.version == placed.through),
        "the reseated home ships the global records a shard has not applied (V6)");
}

/// SHARD-v1 §8 step 2, stage 2: a merged shard's frames lie copied in the `Adopted` that took them back, not in home's
/// log, so a home resumed over the log reads their time from the copies.
#[test]
fn a_resumed_home_reads_the_time_of_a_copied_adopted_tail() {
    use rtdb_shard_proof::record::AdoptedTail;
    let restored = rtdb_history::Entry::single(&rtdb_history::lineage::Restored {
        cap: 9_000, position: Version(1), at: rtdb_value::coord::Lsn(1), root: [1; 32], kept: None, scope_change: None, previous_marker: None,
    }).unwrap();
    let copied = crate::write::records::copied_frame(Version(1), &Record::Beacon, &restored).unwrap();
    let adopted = Record::Shard(ShardRecord::Adopted { place: 1, from: ShardId(1), root: None, giver_edep: None, tail: AdoptedTail::Copied(vec![copied]) });
    let frames = [(logkeeper_contract::Lsn(1), LoggedFrame::record(rtdb_history::frame_header::FrameCoordinates::default(), adopted))];
    let (resume, _) = HomeResume::of_frames(&frames, DbHead::genesis([1; 16])).unwrap();
    assert_eq!(resume.last_time, Some(Timestamp(9_000)), "the copied frame's time bounds the resume");
}

#[tokio::test]
async fn a_home_never_resumes_under_a_home_epoch_below_one_its_log_names() {
    let database = Database::new();
    let resume = HomeResume { home_epoch: HOME_EPOCH.0, ..HomeResume::after(Version(1), None) };
    let meta = DbHead::genesis([1; 16]);
    let log = Arc::clone(&database.log) as Arc<dyn HomeLog>;
    assert!(Home::resuming(Arc::clone(&log), rtdb_history::frame_header::FrameCoordinates::default(), WriterEpoch(HOME_EPOCH.0 - 1), meta.clone(), resume.clone()).is_err());
    assert!(Home::resuming(log, rtdb_history::frame_header::FrameCoordinates::default(), HOME_EPOCH, meta, resume).is_ok(), "the same seat resumes");
}

/// Home's timed declaration that `public.orders` is placed by `customer`, a global record of the visible class.
fn timed_declaration(before: i64) -> GuardedWrite {
    GuardedWrite {
        key: b"declare orders placement".to_vec(),
        require: Vec::new(),
        window: Window { not_before: None, before: Some(Timestamp(before)), not_after: None },
        guards: Vec::new(),
        then: vec![CatalogEffect::Declare {
            table: TableRef::new("public", "orders"),
            change: rtdb_tx::transact::Declaration::Place(rtdb_value::id::PlacementClass::PlaceBy { column: "customer".into() }),
        }].into(),
        otherwise: Effects::default(),
        requires: Vec::new(),
        adapter: None,
        request_digest: None,
        request_memory: None,
        anchor: Place::Home,
    }
}

#[tokio::test]
async fn home_s_own_timed_write_that_may_write_a_global_record_runs_and_ships_when_admitted() {
    use rtdb_tx::transaction_api::settlement::Outcome;

    for (witness, settles) in [(1_500, true), (2_500, false)] {
        let database = Database::witnessed(witness);
        let placed = database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
        let mut home = database.writer_witnessed(ShardId::HOME, HOME_EPOCH.0).await;
        let replies = home.transact(&[timed_declaration(2_000)]).await;
        let receipt = replies[0].as_ref().unwrap_or_else(|error| panic!("witness {witness}: home runs its own timed global write: {error:?}"));
        assert_eq!(matches!(receipt.outcome, Outcome::Refused { .. }), !settles, "witness {witness}: {receipt:?}");
        let at = Version(receipt.basis.position());

        let shipped = database.home.forwarded(ShardId(1), Version(0), placed.through).await.unwrap().globals;
        if settles {
            assert_eq!(shipped.iter().map(|global| global.version).collect::<Vec<_>>(), vec![at],
                "witness {witness}: the admitted timed global write ships at its own version");
            assert!(crate::owner::writer::holds_transaction(&shipped[0].sections), "it ships as the transaction's TxBatch entry");
        } else {
            assert!(shipped.is_empty(), "witness {witness}: a refused timed write ships nothing: {shipped:?}");
        }
        let granted = database.home.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap();
        assert!(granted.grants[0].version > at, "witness {witness}: the gate opens once the decision lands");

        // A home resumed over the log rebuilds the same global records.
        let (resume, _) = HomeResume::of_frames(&database.log.frames(), DbHead::genesis([1; 16])).unwrap();
        let expected = if settles { vec![placed.through, at] } else { vec![placed.through] };
        assert_eq!(resume.globals.iter().map(|global| global.version).collect::<Vec<_>>(), expected, "witness {witness}");
    }
}


/// A cross-shard share folds at the decision's version on a shard's own stream (SHARD-v2 §4), a participant's from its
/// copy and the coordinator's from its `Xact`, and a refusal, a void and an empty copy fold nothing.
#[tokio::test]
async fn a_shard_stream_folds_a_cross_shard_share_at_its_version_and_nothing_else_of_the_protocol() {
    use rtdb_shard_proof::record::{CopyKind, HolderSlots, Share, ShareKind, XactOutcome};
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let receipt = home.transact(&[delete(b"a", Place::Home)]).await;
    let at = Version(version(&receipt[0]));
    let share = database.log.frames().into_iter().find_map(|(lsn, frame)| {
        let held = frame.version(lsn).ok()?;
        if held != at { return None; }
        rtdb_tx::transact::TransactionRecord::from_entry(&frame.sections, &rtdb_shard_proof::PlacedRecordFacts).ok().flatten().map(|record| record.encode().unwrap().to_vec())
    }).unwrap();
    let copy = Record::Shard(ShardRecord::Copy { v: 5, kind: CopyKind::Xact { share: share.clone(), sections: Vec::new() } });
    let (folds_at, record) = crate::owner::writer::stream_record(Version(9), &copy, &rtdb_history::Entry::default(), home.head(), ShardId::HOME, &rtdb_shard_proof::PlacedRecordFacts).unwrap().unwrap();
    assert_eq!(folds_at, Version(5), "a share folds at the decision's version, not at its copy's");
    assert!(matches!(record, rtdb_tx::transact::TransactionRecord::Tx(_)));

    let xact = Record::Shard(ShardRecord::Xact {
        v: 5, transaction: [2; 32], coordinator: ShardId::HOME, outcome: XactOutcome::Commit,
        writes: vec![
            Share { kind: ShareKind::Coordinator, hold: None, shard: ShardId::HOME, payload: share, sections: Vec::new() },
            Share {
                kind: ShareKind::Holder(HolderSlots { held_at: Version(4), terminal_at: Version(7) }),
                hold: None, shard: ShardId(1), payload: vec![9], sections: Vec::new(),
            },
        ],
        scoped: None,
    });
    let (folds_at, _) = crate::owner::writer::stream_record(Version(6), &xact, &rtdb_history::Entry::default(), home.head(), ShardId::HOME, &rtdb_shard_proof::PlacedRecordFacts).unwrap().unwrap();
    assert_eq!(folds_at, Version(5), "the coordinator folds its own share from its Xact, at the decision's version");

    let refused = ShardRecord::Xact {
        v: 5, transaction: [2; 32], coordinator: ShardId(1), outcome: XactOutcome::Refuse, scoped: None,
        writes: vec![Share { kind: ShareKind::Coordinator, hold: None, shard: ShardId(1), payload: Vec::new(), sections: Vec::new() }],
    };
    let empty = ShardRecord::Copy { v: 5, kind: CopyKind::Xact { share: Vec::new(), sections: Vec::new() } };
    for record in [refused, empty, ShardRecord::Copy { v: 5, kind: CopyKind::Refuse }, ShardRecord::Copy { v: 5, kind: CopyKind::Void }] {
        let record = Record::Shard(record);
        assert!(crate::owner::writer::stream_record(Version(9), &record, &rtdb_history::Entry::default(), home.head(), ShardId::HOME, &rtdb_shard_proof::PlacedRecordFacts).unwrap().is_none(), "{record:?}");
    }
}

/// A database whose keepers witness every append at `upper` and whose newest witnessed lower bound reads `lower`.
fn windowed(lower: &Arc<std::sync::atomic::AtomicI64>, upper: i64) -> Database {
    use std::sync::atomic::Ordering;
    let seen = Arc::clone(lower);
    let log = Arc::new(MemoryHomeLog::witnessed_by(logkeeper_contract::Lsn(1), Arc::new(move || Timestamp(upper)))
        .with_lower(Arc::new(move || Timestamp(seen.load(Ordering::SeqCst)))));
    let home = Home::new(Arc::clone(&log) as Arc<dyn HomeLog>, rtdb_history::frame_header::FrameCoordinates::default(), HOME_EPOCH, Version(0),
        DbHead::genesis([1; 16]));
    Database::over(home, log)
}

/// Pass E-window at N = 2: a shard writer judges a write's `not_before` on the keepers' witnessed lower bound its grant
/// carries, not on its own clock (1_000 here, past `not_before`), so no write commits while the bound is before it.
#[tokio::test]
async fn a_shard_s_write_with_a_not_before_waits_for_the_keepers_witnessed_lower_bound() {
    use std::sync::atomic::{AtomicI64, Ordering};
    let lower = Arc::new(AtomicI64::new(500));
    let database = windowed(&lower, 5_000);
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut one = database.writer(ShardId(1), 1).await;
    let window = Window { not_before: Some(Timestamp(800)), ..Window::default() };
    let write = || GuardedWrite { window, ..delete(b"windowed", ONE) };

    let appended = database.own_frames(ShardId(1)).len();
    let early = one.transact(&[write()]).await;
    let refused = early[0].as_ref().expect_err("a write whose witnessed lower bound is before its not_before commits no receipt");
    assert_eq!(refused.code, rtdb_tx::errors::WINDOW_PENDING);
    assert_eq!(database.own_frames(ShardId(1)).len(), appended, "nothing of it was appended");

    lower.store(900, Ordering::SeqCst);
    let admitted = one.transact(&[write()]).await;
    assert!(admitted[0].is_ok(), "once the witnessed lower bound reaches not_before it commits: {:?}", admitted[0]);
    assert_eq!(one.head().meta.witnessed_lo(), None, "a shard writer other than home folds no witness into its fold metadata");
}

/// SHARD-v2 §3 (audit of the Mark's last grants): a released grant lowers the next Mark's listing, and its frame can
/// never land, so a reader that passes it by is sound: home admits a frame only at a version still outstanding.
#[tokio::test]
async fn a_released_grant_lowers_the_next_mark_and_its_frame_is_refused_for_good() {
    use crate::MarkVector;
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.home.set_mark_backstop(std::time::Duration::from_millis(20));
    let port = database.port(ShardId(1)).await;
    let batch = |frames: Vec<ShardFrame>, released: Vec<Version>| FrameBatch {
        terms: Default::default(), shard: ShardId(1), epoch: 1, home_epoch: HOME_EPOCH, frames, released,
    };
    let first = port.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap().grants[0].version;
    port.submit(batch(vec![ShardFrame::record(first, Record::Beacon)], Vec::new())).await.unwrap().unwrap();
    let second = port.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap().grants[0].version;
    database.home.mark_through(second).await.unwrap();
    let listed = |database: &Database| MarkVector::of_placement(&database.home.placement()).unwrap().last_grant.get(&ShardId(1)).copied();
    assert_eq!(listed(&database), Some(second), "granted and unwritten: listed at the grant");

    assert_eq!(port.submit(batch(Vec::new(), vec![second])).await.unwrap(), None);
    let attached = database.home.attach();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while database.home.unaccounted() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }).await.expect("the backstop lists the release");
    drop(attached);
    assert_eq!(listed(&database), Some(first), "released: the next Mark lists the last frame");

    let late = port.submit(batch(vec![ShardFrame::record(second, Record::Beacon)], Vec::new())).await.unwrap_err();
    assert!(is_stale(&late), "a frame at a released version is refused, so no reader that passed it is wrong");
}

/// SHARD-v2 §3: a follower or feed registers with home through the shard port, not through home's process: the
/// registration holds home's backstop Mark while it lives, and is a lease that a renewal extends without an append.
#[tokio::test]
async fn a_registration_through_the_port_holds_the_backstop_mark_and_is_a_lease_that_renews() {
    use crate::{ATTACH_TTL, HomeRegistration};
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.home.set_mark_backstop(std::time::Duration::from_millis(20));
    let port = database.port(ShardId(1)).await;
    let mut one = database.writer(ShardId(1), 1).await;
    one.transact(&[delete(b"a", ONE)]).await.remove(0).unwrap();
    assert!(database.home.unaccounted());

    let registered = HomeRegistration::open(Arc::clone(&port)).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while database.home.unaccounted() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }).await.expect("the backstop accounts for the grant while a registration through the port is live");
    drop(registered);

    let first = port.register(None).await.unwrap();
    assert_eq!(first.ttl, ATTACH_TTL, "the registration is a lease of ATTACH_TTL");
    assert_eq!(port.register(Some(first.id)).await.unwrap().id, first.id, "a renewal keeps the registration");
    let appended = database.log.frames().len();
    port.register(Some(first.id)).await.unwrap();
    assert_eq!(database.log.frames().len(), appended, "renewing a registration appends nothing");
    let unknown = port.register(Some(first.id + 1_000)).await.unwrap();
    assert_ne!(unknown.id, first.id + 1_000, "home answers a new registration for one it does not hold");
}
