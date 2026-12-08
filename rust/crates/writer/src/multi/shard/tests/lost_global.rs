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

    async fn append(&self, frames: Vec<LoggedFrame>) -> Result<HomeAppended> {
        let placing = frames.iter().any(|frame| matches!(&frame.record, Record::Shard(ShardRecord::Place { shard, .. }) if *shard == ShardId(2)));
        if placing && self.armed.swap(false, Ordering::SeqCst) {
            if self.lands {
                self.inner.append(frames).await?;
            }
            return Err(Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb/test-lost", "The append's answer was lost"));
        }
        self.inner.append(frames).await
    }

    async fn stream_end(&self, shard: ShardId, after: Version) -> Result<Vec<CommittedFrame>> {
        if !self.readable.load(Ordering::SeqCst) {
            return Err(Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb/test-unreadable", "The log cannot be read yet"));
        }
        self.inner.stream_end(shard, after).await
    }
}

/// A database whose home log loses the answer of the `Place` of shard 2, after shard 1 was placed.
async fn lost_place(lands: bool) -> (Database, Arc<AtomicBool>) {
    let inner = Arc::new(MemoryHomeLog::starting_at(logkeeper_contract::Lsn(1)));
    let readable = Arc::new(AtomicBool::new(false));
    let log = Arc::new(LosesPlace { inner: Arc::clone(&inner), lands, armed: AtomicBool::new(true), readable: Arc::clone(&readable) });
    let home = Home::new(log as Arc<dyn HomeLog>, rtdb_log::frame_header::FrameCoordinates::default(), HOME_EPOCH, Version(0), FoldMeta::new([1; 16]));
    let database = Database { home, log: inner, store: Arc::new(rtdb_store::memory::MemoryStore::default()) };
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let lost = database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap_err();
    assert_eq!(lost.code, "rtdb/test-lost");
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
