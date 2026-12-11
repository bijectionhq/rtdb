//! SHARD-v1 V6: a global record of home's whose append's outcome was lost may have landed, so its version keeps the
//! gate shut until home reads it back; no shard is granted above it before.

use std::{sync::atomic::{AtomicBool, Ordering}, time::Duration};

use super::*;

/// Home's log that loses the answer of its first append holding a `Place` of shard 2, which lands (`lands`) or not, and
/// reads nothing back until `readable`.
struct LosesPlace {
    inner: Arc<MemoryHomeLog>,
    lands: bool,
    armed: AtomicBool,
    readable: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl HomeLog for LosesPlace {
    fn next(&self) -> logkeeper_contract::Lsn { self.inner.next() }

    async fn version_ceiling(&self) -> Result<Option<Version>> { self.inner.version_ceiling().await }

    async fn raise_version_ceiling(&self, ceiling: Version) -> Result<Version> { self.inner.raise_version_ceiling(ceiling).await }

    async fn append(&self, frames: Vec<LoggedFrame>) -> Result<HomeAppended> {
        let placing = frames.iter().any(|frame| matches!(&frame.record, Record::Shard(ShardRecord::Place { shard, .. }) if *shard == ShardId(2)));
        if placing && self.armed.swap(false, Ordering::SeqCst) {
            if self.lands {
                self.inner.append(frames).await?;
            }
            return Err(Anomaly::from_code(super::TEST_LOST_APPEND, "The append's answer was lost"));
        }
        self.inner.append(frames).await
    }

    async fn stream_end(&self, shard: ShardId, after: Version) -> Result<Vec<CommittedFrame>> {
        if !self.readable.load(Ordering::SeqCst) {
            return Err(Anomaly::from_code(super::TEST_UNREADABLE, "The log cannot be read yet"));
        }
        self.inner.stream_end(shard, after).await
    }
}

/// A database whose home log loses the answer of the `Place` of shard 2, which takes a range of shard 1 (so that shard 1
/// is the giving shard that the lost record gates), after shard 1 was placed.
async fn lost_place(lands: bool) -> (Database, Arc<AtomicBool>) {
    let inner = Arc::new(MemoryHomeLog::starting_at(logkeeper_contract::Lsn(1)));
    let readable = Arc::new(AtomicBool::new(false));
    let log = Arc::new(LosesPlace { inner: Arc::clone(&inner), lands, armed: AtomicBool::new(true), readable: Arc::clone(&readable) });
    let home = Home::new(log as Arc<dyn HomeLog>, rtdb_history::frame_header::FrameCoordinates::default(), HOME_EPOCH, Version(0), DbHead::genesis([1; 16]));
    let database = Database::over(home, inner);
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let lost = database.home.place(vec![tail_of_one()], ShardId(2), 1).await.unwrap_err();
    assert_eq!(lost.code, super::TEST_LOST_APPEND);
    (database, readable)
}

/// Whether `granted` ships the `Place` of shard 2.
fn ships_second_place(granted: &Granted) -> bool {
    granted.globals.iter().any(|global| matches!(&global.record, Record::Shard(ShardRecord::Place { shard, .. }) if *shard == ShardId(2)))
}

/// A lost global that landed keeps every other shard's grants shut until home reads it back, then ships it.
#[tokio::test]
async fn a_lost_global_that_landed_keeps_the_gate_shut_until_home_reads_it_back() {
    let (database, readable) = lost_place(true).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let waiting = tokio::time::timeout(Duration::from_millis(50), database.home.grant(ask(ShardId(1), 1, HOME_EPOCH))).await;
    assert!(waiting.is_err(), "no shard is granted above a global record that may have landed, before home learns the outcome");
    assert!(database.home.grant(ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH)).await.is_ok(), "home's own grants never wait");

    readable.store(true, Ordering::SeqCst);
    Arc::clone(&database.home).recover_lost().await;
    let granted = tokio::time::timeout(Duration::from_secs(5), database.home.grant(ask(ShardId(1), 1, HOME_EPOCH)))
        .await.expect("grants proceed once recovery folded it").unwrap();
    assert!(ships_second_place(&granted), "the recovered record ships to the shard with its next grant");
    assert!(database.home.placement().epoch(ShardId(2)).is_some(), "home folded the recovered Place into its placement map");
}

/// A lost global that did not land opens the gate once home reads the log back, and ships nothing.
#[tokio::test]
async fn a_lost_global_that_did_not_land_opens_the_gate_when_home_reads_the_log_back() {
    let (database, readable) = lost_place(false).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let waiting = tokio::time::timeout(Duration::from_millis(50), database.home.grant(ask(ShardId(1), 1, HOME_EPOCH))).await;
    assert!(waiting.is_err(), "the gate holds while the outcome is unknown");

    readable.store(true, Ordering::SeqCst);
    Arc::clone(&database.home).recover_lost().await;
    let granted = tokio::time::timeout(Duration::from_secs(5), database.home.grant(ask(ShardId(1), 1, HOME_EPOCH)))
        .await.expect("grants proceed once recovery found it did not land").unwrap();
    assert!(!ships_second_place(&granted), "a record that never landed ships nothing");
    assert!(database.home.placement().epoch(ShardId(2)).is_none());
}

/// Home's log that loses the answer of the next append once `armed`, which lands (`lands`) or not.
struct LosesNext {
    inner: Arc<MemoryHomeLog>,
    lands: bool,
    armed: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl HomeLog for LosesNext {
    fn next(&self) -> logkeeper_contract::Lsn { self.inner.next() }

    async fn version_ceiling(&self) -> Result<Option<Version>> { self.inner.version_ceiling().await }

    async fn raise_version_ceiling(&self, ceiling: Version) -> Result<Version> { self.inner.raise_version_ceiling(ceiling).await }

    async fn append(&self, frames: Vec<LoggedFrame>) -> Result<HomeAppended> {
        if self.armed.swap(false, Ordering::SeqCst) {
            if self.lands {
                self.inner.append(frames).await?;
            }
            return Err(Anomaly::from_code(super::TEST_LOST_APPEND, "The append's answer was lost"));
        }
        self.inner.append(frames).await
    }

    async fn stream_end(&self, shard: ShardId, after: Version) -> Result<Vec<CommittedFrame>> { self.inner.stream_end(shard, after).await }
}

/// Home's own writer is granted two versions and appends its first, whose answer is lost (it landed, or not); it reopens.
/// Home settles its own end with a Mark before it reads it, and releases the version that never landed: no granted
/// version stays outstanding, a frame that did land is read and not skipped, and the settling frame is a Mark.
async fn home_s_writer_reopens_after_a_lost_append(lands: bool) {
    let inner = Arc::new(MemoryHomeLog::starting_at(logkeeper_contract::Lsn(1)));
    let armed = Arc::new(AtomicBool::new(false));
    let log = Arc::new(LosesNext { inner: Arc::clone(&inner), lands, armed: Arc::clone(&armed) });
    let home = Home::new(log as Arc<dyn HomeLog>, rtdb_history::frame_header::FrameCoordinates::default(), HOME_EPOCH, Version(0), DbHead::genesis([1; 16]));
    let database = Database::over(home, inner);

    let mut two = ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH);
    two.asks.push(two.asks[0]);
    let granted = database.home.grant(two).await.unwrap();
    let (first, second) = (granted.grants[0].version, granted.grants[1].version);
    assert!(!database.home.complete_through(ShardId::HOME, second), "both granted versions are outstanding");

    armed.store(true, Ordering::SeqCst);
    let lost = submit_one(&database.home, ShardId::HOME, HOME_EPOCH.0, first).await.unwrap_err();
    assert_eq!(lost.code, super::TEST_LOST_APPEND);

    let reopened = OwnerPort::reopen(database.home.as_ref(), ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH, Version(0), vec![second]).await.unwrap();
    assert_eq!(reopened.landed.iter().any(|frame| frame.version == first), lands, "a frame that landed is read, one that did not never is");
    let marker = reopened.landed.last().expect("the marker is above every granted version");
    assert!(marker.version > second, "home's marker settled the end above every version home's writer was granted");
    assert!(matches!(marker.record, Record::Shard(ShardRecord::Mark { .. })), "the settling frame is a Mark");
    assert!(database.home.complete_through(ShardId::HOME, marker.version), "no version home's writer was granted stays outstanding");
    assert_eq!(database.home.stream_head(ShardId::HOME), Some(marker.version));
}

#[tokio::test]
async fn home_s_reopen_settles_its_own_end_with_a_mark_and_reads_the_frame_that_landed() {
    home_s_writer_reopens_after_a_lost_append(true).await;
}

#[tokio::test]
async fn home_s_reopen_releases_the_versions_of_a_lost_append_that_never_landed() {
    home_s_writer_reopens_after_a_lost_append(false).await;
}
