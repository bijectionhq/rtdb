//! In-memory keepers on the caller's Tokio runtime, behind the same adapter as hosted logs.

use std::sync::{Arc, atomic::{AtomicBool, Ordering}};

use bytes::Bytes;
use futures::future::BoxFuture;
use logkeeper::{Log, LogBackend, Precondition, Refusal, WriteError};
use logkeeper_testkit::{Node, TestCluster};
use rtdb_domain::placement::Scope;
use rtdb_storage_encoding::coord::{Cut, DatabaseId, Lsn};
use uuid::Uuid;

use crate::{Adapter, AppendBatch, AppendOutcome, DurableRoot, Frame, RtdbLog, StorageRefusal};

pub mod cluster;
pub mod timed;

pub fn memory_log() -> Adapter {
    Adapter::bind(TestCluster::builder().build().log(Node(0)))
}

impl Adapter {
    /// The logs of `scope` for a client of in-memory keepers, which hold it for a member of the pool.
    pub fn hosted(client: Log, scope: &Scope) -> Result<Self, StorageRefusal> {
        let reader = client.reader();
        Self::certified(client, reader, scope, true)
    }
}

/// Exercise the interval between a drop and the keeper's scheduled checkpoint.
pub fn scheduled_drop_log() -> Adapter {
    let cluster = TestCluster::builder().build();
    for replica in cluster.replicas() { cluster.checkpoint_drops_on_schedule(replica); }
    Adapter::bind(cluster.log(Node(0)))
}

/// A fresh log whose node cannot reach any replica.
pub fn partitioned_log() -> Adapter {
    let cluster = TestCluster::builder().build();
    let node = Node(0);
    for replica in cluster.replicas() { cluster.partition(node, replica); }
    Adapter::bind(cluster.log(node))
}

pub struct TrimHold(Arc<AtomicBool>);

impl TrimHold {
    pub fn release(self) { self.0.store(false, Ordering::Release); }
}

/// Refuse trim until the caller releases the hold, including on existing admin handles.
pub fn held_log() -> (Adapter, TrimHold) {
    let log = TestCluster::builder().build().log(Node(0));
    let held = Arc::new(AtomicBool::new(true));
    (Adapter::bind(RetentionHold { log, held: held.clone() }), TrimHold(held))
}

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

    fn advance_trim<'a>(
        &'a self, cursor: &'a logkeeper::LogCursor, root: logkeeper::Digest32,
    ) -> BoxFuture<'a, Result<logkeeper::TrimProgress, WriteError>> {
        if self.held.load(Ordering::Acquire) {
            let why = Precondition::StillNeeded { through: cursor.through() };
            return Box::pin(async move { Err(WriteError::Refused(Refusal::Precondition(why))) });
        }
        LogBackend::advance_trim(&self.log, cursor, root)
    }
}

/// Obtain a real trim cursor by committing one packet to a fresh log.
pub async fn trimmed_root(database: Uuid, through: Lsn, digest: [u8; 32]) -> DurableRoot {
    let log = memory_log();
    let id = DatabaseId::from_uuid(database);
    log.birth(id, [1; 32]).await.unwrap();
    let writer = log.open_writer(id).await.unwrap();
    let epoch = writer.generation().epoch();
    let frames: Vec<_> = (1..=through.0)
        .map(|version| Frame { cut: Cut::new(id.0, version), epoch, body: Bytes::from_static(b"record") }).collect();
    let batch = AppendBatch::new(Lsn(1), &frames).unwrap();
    let append = match writer.append_payloads(batch).await {
        AppendOutcome::Committed(append) => append,
        other => panic!("a new log must commit the root prefix: {other:?}"),
    };
    log.admin().trim(append.cursor(), digest).await.unwrap()
}
