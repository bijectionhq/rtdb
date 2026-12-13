//! Home failover (SHARD-v2 §7, V9′): the new home grants nothing until every shard registered its epoch or was failed
//! over, a shard refuses a new grant of an older home epoch, and a frame the old home granted stays valid across the
//! failover only while the frame-validity conditions hold.

use crate::write::placement::HeadFold;
use std::{collections::{BTreeMap, BTreeSet}, sync::atomic::{AtomicBool, Ordering}, time::Duration};

use super::*;

fn database_of(shard: u32) -> uuid::Uuid { uuid::Uuid::from_u128(0x6_0000 + u128::from(shard)) }

/// The place of shard 2's quarter in [`staged`].
const TWO_AT: Place = Place::At([0x90, 0, 0, 0]);

/// A database whose shards `1..shards` own one quarter each from `0x40` and each write their own log; with the ports.
async fn staged(shards: u32) -> (Database, Arc<MemoryShardDatabases>, BTreeMap<ShardId, Arc<OwnLogPort>>) {
    let database = Database::new();
    let databases = Arc::new(MemoryShardDatabases::new());
    let mut ports = BTreeMap::new();
    for shard in 1..shards {
        let first = 0x40 * u8::try_from(shard).unwrap();
        database.home.place(vec![quarter(first)], ShardId(shard), 1).await.unwrap();
        let port = crate::multi::own::own_log::stream_to_own(
            &database.home, ShardId(shard), Arc::clone(&databases) as Arc<dyn ShardDatabases>, database_of(shard), 16, None,
        ).await.unwrap();
        ports.insert(ShardId(shard), Arc::new(port));
    }
    (database, databases, ports)
}

fn reseated(database: &Database) -> Arc<Home> {
    reseat_in_memory_home(&database.home, &database.log, DbHead::genesis([1; 16])).unwrap()
}

/// A frame the old home granted `shard` at `version`, which its writer submits under the old home epoch.
fn granted_before(shard: u32, epoch: u64, version: Version) -> FrameBatch {
    FrameBatch {
        terms: Default::default(), shard: ShardId(shard), epoch, home_epoch: HOME_EPOCH, released: Vec::new(),
        frames: vec![ShardFrame::record(version, Record::Beacon)],
    }
}

/// A shard's port whose grants come from the deposed home: a zombie that still answers a shard that has not learnt it
/// was replaced.
struct Zombie {
    inner: Arc<OwnLogPort>,
    old: Arc<Home>,
}

#[async_trait::async_trait]
impl crate::OwnerPort for Zombie {
    async fn grant(&self, ask: GrantAsk) -> Result<Granted> {
        let ask = GrantAsk { home_epoch: self.old.home_epoch(), ..ask };
        loop {
            if let Some(granted) = self.old.grant_for(ask.clone(), false).await? {
                return Ok(granted);
            }
        }
    }

    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> { self.inner.submit(batch).await }

    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        self.inner.forwarded(shard, after, globals_after).await
    }

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        self.inner.stream_round(shard, epoch, home_epoch).await
    }


    async fn reopen(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, owed: Vec<Version>) -> Result<Reopened> {
        self.inner.reopen(shard, epoch, home_epoch, after, owed).await
    }
}

#[async_trait::async_trait]
impl ShardPort for Zombie {

    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.inner.completeness(shard, through).await }
}

/// §7 step 4: the new home grants nothing while a shard has neither registered nor been failed over; a shard that does
/// not register within the detection interval is failed over, its successor registers, and grants resume above the lease.
#[tokio::test]
async fn a_dead_shard_is_failed_over_within_the_interval_and_grants_resume() {
    let (database, databases, ports) = staged(3).await;
    let (old_lease, _) = database.home.version_lease().unwrap();
    let new_home = reseated(&database);
    let epoch = new_home.home_epoch();
    assert_eq!(new_home.unregistered(), vec![ShardId(1), ShardId(2)], "a resumed home awaits every shard that writes its own log");

    ports[&ShardId(1)].follow(Arc::clone(&new_home)).await.unwrap();
    new_home.beacon().await.unwrap();
    let held = tokio::time::timeout(Duration::from_millis(100), ports[&ShardId(1)].grant(ask(ShardId(1), 1, epoch))).await;
    assert!(held.is_err(), "no grant is made while shard 2 has neither registered nor been failed over");

    let stragglers = new_home.await_registration(Duration::from_millis(50)).await.unwrap();
    assert_eq!(stragglers, vec![ShardId(2)], "the shard that did not register within the interval is the one to fail over");

    let nodes = vec!["a".to_owned(), "b".to_owned()];
    let (failed_over, successor) = fail_over_own(
        &new_home, Arc::clone(&databases) as Arc<dyn ShardDatabases>, database_of(2), ShardId(2), 1, &nodes, "a",
    ).await.unwrap();
    assert!(failed_over.epoch > 1, "the failover installed a successor under a later shard epoch");
    assert!(new_home.unregistered().is_empty(), "the successor registered before it accepts grants");

    let granted = tokio::time::timeout(Duration::from_secs(5), ports[&ShardId(1)].grant(ask(ShardId(1), 1, epoch))).await
        .expect("grants resume once every shard registered or was failed over").unwrap();
    assert!(granted.grants[0].version > old_lease, "the new home grants above the old lease");

    // The successor is owed the beacon its dead seat never appended: its stream is complete through the old lease once
    // it lands.
    successor.forwarded(ShardId(2), Version(0), Version(0)).await.unwrap();
    assert!(new_home.completeness(ShardId(2), old_lease).await.unwrap());
}

/// The ruling of §7: every shard must register. The new home grants nothing until the last shard did, so a zombie's
/// grant on a shard that registered after the new home's first acknowledged version is refused by the shard, and the
/// grant the new home made lies above the lease the zombie grants below.
#[tokio::test]
async fn a_zombie_old_home_cannot_grant_below_the_new_home_s_first_version_on_a_registered_shard() {
    let (database, databases, ports) = staged(3).await;
    let (old_lease, _) = database.home.version_lease().unwrap();
    let new_home = reseated(&database);
    let epoch = new_home.home_epoch();

    // Shard 1 registered; shard 2 did not, and its port still talks to the deposed home.
    ports[&ShardId(1)].follow(Arc::clone(&new_home)).await.unwrap();
    new_home.beacon().await.unwrap();
    let held = tokio::time::timeout(Duration::from_millis(100), ports[&ShardId(1)].grant(ask(ShardId(1), 1, epoch))).await;
    assert!(held.is_err(), "the new home acknowledges nothing above the lease while shard 2 is unregistered");

    // Shard 2 registers at last, and the new home acknowledges `T1` above the lease.
    let zombie = Arc::new(Zombie { inner: Arc::clone(&ports[&ShardId(2)]), old: Arc::clone(&database.home) });
    let mut two = database.writer_on(ShardId(2), 1, Arc::clone(&zombie) as Arc<dyn ShardPort>).await;
    ports[&ShardId(2)].follow(Arc::clone(&new_home)).await.unwrap();
    two.register_home(epoch);
    let first = tokio::time::timeout(Duration::from_secs(5), ports[&ShardId(1)].grant(ask(ShardId(1), 1, epoch))).await
        .expect("the last registration lets the new home grant").unwrap().grants[0].version;
    assert!(first > old_lease, "the new home's first grant lies above the lease");

    // The zombie still holds unused versions inside its lease and grants one to shard 2, whose writer refuses it.
    let reply = two.transact(&[delete(b"zombie", TWO_AT)]).await.remove(0);
    let error = reply.expect_err("a registered shard refuses a new grant of an older home epoch");
    assert!(is_stale(&error), "{error:?}");
    assert!(databases.frames(database_of(2)).unwrap().into_iter()
        .all(|(_, frame)| !crate::owner::writer::holds_transaction(&frame.sections)),
        "no transaction of the zombie's grant landed on shard 2");
}

/// A frame the old home granted below its lease, to a shard whose epoch is current, survives the failover: it lands in the
/// shard's own log before the beacon.
#[tokio::test]
async fn a_frame_within_the_lease_survives_failover() {
    let (database, databases, ports) = staged(2).await;
    let port = &ports[&ShardId(1)];
    let granted = port.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap().grants[0];
    let (through, until) = database.home.version_lease().unwrap();
    assert!(granted.version <= through && granted.time.unwrap() <= until, "the old home granted within its lease");

    let new_home = reseated(&database);
    port.follow(Arc::clone(&new_home)).await.unwrap();
    let bound = port.submit(granted_before(1, 1, granted.version)).await.unwrap();
    assert!(bound.is_some(), "the frame of the old home epoch landed");
    let landed: Vec<Version> = databases.frames(database_of(1)).unwrap().into_iter()
        .filter(|(_, frame)| frame.sections.is_empty()).map(|(lsn, frame)| frame.version(lsn).unwrap()).collect();
    assert!(landed.contains(&granted.version));

    // Then the beacon, above the lease and the frame; the stream is complete through the old lease.
    new_home.beacon().await.unwrap();
    port.forwarded(ShardId(1), Version(0), Version(0)).await.unwrap();
    assert!(new_home.completeness(ShardId(1), through).await.unwrap());
}

/// A frame fails a condition of §7 and is void: above the lease, under a shard epoch that is not current, or above a
/// gating global the old home had not committed. The refusal is definite, so its shard re-admits the work.
#[tokio::test]
async fn a_frame_that_fails_a_validity_condition_is_void() {
    let (database, _, ports) = staged(2).await;
    let port = &ports[&ShardId(1)];
    let granted = port.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap().grants[0];
    let (through, _) = database.home.version_lease().unwrap();

    let new_home = reseated(&database);
    port.follow(Arc::clone(&new_home)).await.unwrap();
    let above = port.submit(granted_before(1, 1, Version(through.0 + 1))).await.unwrap_err();
    assert!(is_stale(&above), "a version above the lease was never the old home's to grant");
    let epoch = port.submit(granted_before(1, 2, granted.version)).await.unwrap_err();
    assert!(is_stale(&epoch), "the shard's own epoch is not current");

    // A gating global the old home had begun and never committed: the frame above it is void.
    let (resume, meta) = HomeResume::of_frames(&database.log.frames(), DbHead::genesis([1; 16])).unwrap();
    let resume = HomeResume { gating: BTreeSet::from([Version(granted.version.0 - 1)]), ..resume };
    let home_epoch = WriterEpoch(database.home.home_epoch().0 + 1);
    let gated = Home::resuming(
        Arc::clone(&database.log) as Arc<dyn HomeLog>, rtdb_history::frame_header::FrameCoordinates::default(), home_epoch, meta, resume,
    ).unwrap();
    port.follow(Arc::clone(&gated)).await.unwrap();
    let void = port.submit(granted_before(1, 1, granted.version)).await.unwrap_err();
    assert!(is_stale(&void), "a frame above an uncommitted gating global is void");
}

/// Home's ask for one transaction that may write a visible-class global record.
fn global_ask(epoch: WriterEpoch) -> GrantAsk {
    let mut asks = ask(ShardId::HOME, epoch.0, epoch);
    asks.asks = vec![Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: true }];
    asks
}

/// Home's log that reads nothing back until `readable`: a log whose readback of the old home's last frames is not yet
/// possible.
struct Unreadable {
    inner: Arc<MemoryHomeLog>,
    readable: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl HomeLog for Unreadable {
    fn next(&self) -> logkeeper_contract::Lsn { self.inner.next() }

    async fn version_ceiling(&self) -> Result<Option<Version>> { self.inner.version_ceiling().await }

    async fn raise_version_ceiling(&self, ceiling: Version) -> Result<Version> { self.inner.raise_version_ceiling(ceiling).await }

    async fn append(&self, frames: Vec<LoggedFrame>) -> Result<HomeAppended> { self.inner.append(frames).await }

    async fn stream_end(&self, shard: ShardId, after: Version) -> Result<Vec<CommittedFrame>> {
        if !self.readable.load(Ordering::SeqCst) {
            return Err(Anomaly::from_code(super::TEST_UNREADABLE, "The log cannot be read yet"));
        }
        self.inner.stream_end(shard, after).await
    }
}

/// A home that took a visible-class global and died before it landed: the frame the old home granted below it survives
/// the failover, the one above it is void and its shard re-admits the work at a fresh version (§7 condition 4).
#[tokio::test]
async fn a_frame_above_the_gating_global_a_dead_home_never_committed_is_void_and_one_below_survives() {
    let (database, _, ports) = staged(2).await;
    let port = &ports[&ShardId(1)];
    let below = port.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap().grants[0].version;
    let gating = database.home.grant(global_ask(HOME_EPOCH)).await.unwrap().grants[0].version;
    assert!(gating > below);
    let (through, _) = database.home.version_lease().unwrap();
    let above = Version(gating.0 + 1);
    assert!(above <= through, "the frame above the global lies within the lease: only the gating global voids it");
    assert_eq!(database.home.uncommitted_globals(), BTreeSet::from([gating]), "the old home began the global and never committed it");

    let new_home = reseated(&database);
    port.follow(Arc::clone(&new_home)).await.unwrap();
    assert!(port.submit(granted_before(1, 1, below)).await.unwrap().is_some(), "a frame below the gating global survives");
    let void = port.submit(granted_before(1, 1, above)).await.unwrap_err();
    assert!(is_stale(&void), "a frame above the uncommitted gating global is void");

    // The shard re-admits the work: the new home grants it a fresh version above the lease, and that frame lands.
    new_home.beacon().await.unwrap();
    let epoch = new_home.home_epoch();
    let fresh = tokio::time::timeout(Duration::from_secs(5), port.grant(ask(ShardId(1), 1, epoch))).await
        .expect("home read the global back, never landed, and its gate opened").unwrap().grants[0].version;
    assert!(fresh > through);
    let batch = FrameBatch { home_epoch: epoch, ..granted_before(1, 1, fresh) };
    assert!(port.submit(batch).await.unwrap().is_some(), "the re-admitted work lands at its fresh version");
}

/// A gating global whose landing the resumed home cannot read back yet keeps every other shard's grants shut, and a frame
/// above it void, until the readback; one never found leaves the gate and still voids what lies above it.
#[tokio::test]
async fn a_possibly_landed_global_keeps_gating_until_the_readback() {
    let (database, _, ports) = staged(2).await;
    let port = &ports[&ShardId(1)];
    let gating = database.home.grant(global_ask(HOME_EPOCH)).await.unwrap().grants[0].version;

    let readable = Arc::new(AtomicBool::new(false));
    let log = Arc::new(Unreadable { inner: Arc::clone(&database.log), readable: Arc::clone(&readable) });
    let frames = database.log.frames();
    let (resume, meta) = HomeResume::of_frames(&frames, DbHead::genesis([1; 16])).unwrap();
    let resume = resume.gating_over(database.home.uncommitted_globals(), &frames).unwrap();
    assert_eq!(resume.gating, BTreeSet::from([gating]), "the installed end does not hold the global");
    let epoch = WriterEpoch(database.home.home_epoch().0 + 1);
    let new_home = Home::resuming(log as Arc<dyn HomeLog>, rtdb_history::frame_header::FrameCoordinates::default(), epoch, meta, resume).unwrap();
    port.follow(Arc::clone(&new_home)).await.unwrap();
    new_home.beacon().await.unwrap();

    let waiting = tokio::time::timeout(Duration::from_millis(100), port.grant(ask(ShardId(1), 1, epoch))).await;
    assert!(waiting.is_err(), "no shard is granted above a global that may have landed, before home reads it back");

    readable.store(true, Ordering::SeqCst);
    Arc::clone(&new_home).recover_lost().await;
    tokio::time::timeout(Duration::from_secs(5), port.grant(ask(ShardId(1), 1, epoch))).await
        .expect("the readback found no global, so the gate opened").unwrap();
    let void = port.submit(granted_before(1, 1, Version(gating.0 + 1))).await.unwrap_err();
    assert!(is_stale(&void), "a global that never landed is never committed: a frame above it stays void");
}

/// What the installed end holds is committed and durable, so it gates nothing; a lone home takes no gating global.
#[tokio::test]
async fn the_installed_end_holds_what_it_committed_and_a_lone_home_gates_nothing() {
    let (database, _, _) = staged(2).await;
    let frames = database.log.frames();
    let held = frames[0].1.version(frames[0].0).unwrap();
    let (resume, _) = HomeResume::of_frames(&frames, DbHead::genesis([1; 16])).unwrap();
    let resume = resume.gating_over([held, Version(held.0 + 1_000)], &frames).unwrap();
    assert_eq!(resume.gating, BTreeSet::from([Version(held.0 + 1_000)]), "a global the log holds is committed");

    let lone = Database::new();
    assert!(lone.home.uncommitted_globals().is_empty(), "no global is uncommitted at rest");
    assert!(HomeResume::after(Version(0), None).gating.is_empty(), "N = 1: a resume starts with no gating set");
}

#[tokio::test]
async fn idle_registration_releases_a_scoped_grant_whose_reply_never_arrived() {
    let (database, _, ports) = staged(2).await;
    let coordinator = ShardId(1);
    let port = &ports[&coordinator];
    let received = port.grant(ask(coordinator, 1, HOME_EPOCH)).await.unwrap().grants[0].version;
    let unreceived = database.home.grant_for(ask(coordinator, 1, HOME_EPOCH), true).await.unwrap().unwrap().grants[0].version;
    let (resume, meta) = HomeResume::of_frames(&database.log.frames(), DbHead::genesis([1; 16])).unwrap();
    let control = ShardRecord::ScopedGrant {
        v: unreceived.0, coordinator, participants: vec![ShardId::HOME, coordinator],
        scope: rtdb_format::log_record::shard::ScopedErase {
            plan: [7; 32], units: vec![rtdb_value::unit_digest::UnitAnchorKey::of(b"registration").unwrap()], resolves: None,
        },
        marked: 0,
    };
    let meta = meta.fold_shard_control(&control, unreceived.0 + 1).unwrap();
    let new_home = Home::resuming(
        Arc::clone(&database.log) as Arc<dyn HomeLog>, Default::default(), WriterEpoch(HOME_EPOCH.0 + 1), meta, resume,
    ).unwrap();

    assert!(new_home.scoped_owed(unreceived).is_none());
    port.follow(Arc::clone(&new_home)).await.unwrap();
    let owed = new_home.scoped_owed(unreceived).unwrap();
    assert_eq!(owed.len(), 1);
    assert_eq!(owed[0].end, crate::multi::xacts::XactEnd::Void);
    assert!(is_stale(&port.submit(granted_before(1, 1, unreceived)).await.unwrap_err()));
    assert!(port.submit(granted_before(1, 1, received)).await.unwrap().is_some());
}
