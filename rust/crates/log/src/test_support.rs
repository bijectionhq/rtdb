//! In-memory keepers on the caller's Tokio runtime, behind the same adapter as hosted logs.

use bytes::Bytes;
use logkeeper_testkit::{Node, TestCluster};
use rtdb_storage_encoding::coord::{Cut, DatabaseId, Lsn};
use uuid::Uuid;

use crate::{Adapter, AppendBatch, AppendOutcome, DurableRoot, Frame, RtdbLog};

pub fn memory_log() -> Adapter {
    Adapter::bind(TestCluster::builder().build().log(Node(0)))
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
