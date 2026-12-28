//! Exercise trim refusal and retry through the same backend that accepted the append.
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};

use futures::{TryStreamExt, future::BoxFuture};
use logkeeper::{Log, LogBackend, Precondition, Refusal, WriteError};
use logkeeper_testkit::{Node, TestCluster};
use rtdb_log::{Adapter, AppendBatch, AppendOutcome, Frame, MutationError, RtdbLog, StorageRefusal, root_digest};
use rtdb_storage_encoding::coord::{Cut, DatabaseId, Lsn};

struct RetentionHold {
    log: Log,
    held: Arc<AtomicBool>,
}

impl LogBackend for RetentionHold {
    fn client(&self) -> &Log { &self.log }
    fn reader(&self) -> logkeeper::LogReader { self.log.reader() }
    fn writer(&self) -> logkeeper::LogWriter { self.log.writer() }
    fn admin(&self) -> logkeeper::Admin { self.log.admin() }
    fn log_ref_of(&self, id: logkeeper::LogId) -> logkeeper::LogRef { self.log.log_ref_of(id) }

    fn trim<'a>(
        &'a self, cursor: &'a logkeeper::LogCursor, root: logkeeper::Digest32,
    ) -> BoxFuture<'a, Result<logkeeper::DurableRoot, WriteError>> {
        if self.held.load(Ordering::Acquire) {
            let why = Precondition::StillNeeded { through: cursor.through() };
            return Box::pin(async move { Err(WriteError::Refused(Refusal::Precondition(why))) });
        }
        LogBackend::trim(&self.log, cursor, root)
    }
}

#[tokio::test]
async fn a_held_trim_preserves_the_suffix_until_retry_on_the_same_admin_handle() {
    let cluster = TestCluster::builder().cluster("cell-a").scope("domain-a").group("pool-a").build();
    let held = Arc::new(AtomicBool::new(true));
    let log = Adapter::bind(RetentionHold { log: cluster.log(Node(0)), held: held.clone() });
    let database = DatabaseId([4; 16]);
    log.birth(database, root_digest(b"empty")).await.unwrap();
    let writer = log.open_writer(database).await.unwrap();
    let generation = writer.generation();
    let frame = Frame { cut: Cut::new(database.0, 1), epoch: generation.epoch(), body: "payload".into() };
    let packet = AppendBatch::new(Lsn(1), std::slice::from_ref(&frame)).unwrap();
    let AppendOutcome::Committed(receipt) = writer.append_on(generation, packet).await else {
        panic!("the initial append must commit");
    };
    let digest = root_digest(b"image");
    assert_eq!(writer.park(Lsn(1), [0; 32]).await, Err(MutationError::Refused(StorageRefusal::Invalid)));
    writer.park(receipt.cursor().through(), digest).await.unwrap();
    let before = log.durable_root(database).await.unwrap().unwrap();
    assert_eq!(before.cursor(), receipt.cursor());
    assert_eq!(before.digest(), digest);
    assert_eq!(log.state(database).await.unwrap(), Some(rtdb_log::State::Parked { through: Lsn(1), digest }));
    let admin = log.admin();
    let refused = admin.trim(receipt.cursor(), digest).await.unwrap_err();
    assert_eq!(refused, MutationError::Refused(StorageRefusal::StillNeeded { through: Lsn(1) }));
    assert_eq!(log.durable_root(database).await.unwrap(), Some(before));
    let read = log.read(database, Lsn(1), Lsn(1)).unwrap().try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(read, vec![(Lsn(1), frame)]);

    held.store(false, Ordering::Release);
    let installed = admin.trim(receipt.cursor(), digest).await.unwrap();
    assert_eq!(installed.cursor(), receipt.cursor());
    assert!(installed.matches(b"image"));
    assert_eq!(log.durable_root(database).await.unwrap(), Some(installed));
}
