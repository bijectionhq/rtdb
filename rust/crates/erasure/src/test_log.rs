//! The log under the tests of this crate.
//!
//! The log is the real client over a Logkeeper cluster in this process. A test sets only the time that a round proves.

use std::{sync::Arc, time::Duration};

use rtdb_effects::deterministic::{Seed, SeededEntropy};
use rtdb_log::{AppendBatch, AppendOutcome, DurableRoot, Frame, LogCursor, LostCut, RtdbLog, Writer};
use rtdb_log::test_support::timed::{ProvenTime, TimedCluster};
use rtdb_storage_encoding::coord::{Cut, DatabaseId, Lsn};
use uuid::Uuid;

/// How much later than the proven time it can be when a round starts.
const UNCERTAINTY_US: u64 = 2 * rtdb_domain::lapse::ClockBounds::DEFAULT.max_ahead_us;

pub(crate) struct TestLog {
    cluster: TimedCluster,
    pub(crate) time: ProvenTime,
    pub(crate) log: Arc<dyn RtdbLog>,
}

impl TestLog {
    pub(crate) fn new() -> Self {
        let time = ProvenTime::new(UNCERTAINTY_US);
        let cluster = TimedCluster::new(Duration::from_secs(1), Arc::new(SeededEntropy::new(Seed(0))), time.clone());
        Self { log: cluster.log(0), cluster, time }
    }

    /// Opens the log of `db` and appends `records` frames, one version each.
    pub(crate) async fn write(&self, db: Uuid, records: u64) -> (Writer, Option<LogCursor>) {
        let database = DatabaseId::from_uuid(db);
        let writer = self.log.open_writer(database).await.unwrap();
        if records == 0 { return (writer, None); }
        let epoch = writer.generation().epoch();
        let frames: Vec<_> = (1..=records)
            .map(|version| Frame { cut: Cut::new(database.0, version), epoch, body: "record".into() })
            .collect();
        let AppendOutcome::Committed(receipt) = writer.append_payloads(AppendBatch::new(Lsn(1), &frames).unwrap()).await else {
            panic!("a new writer commits at its first position");
        };
        let cursor = receipt.cursor().clone();
        (writer, Some(cursor))
    }

    /// Appends `records` frames to the log of `db`, and installs the root `digest` at the last.
    pub(crate) async fn root_after(&self, db: Uuid, records: u64, digest: [u8; 32]) -> DurableRoot {
        let (_writer, cursor) = self.write(db, records).await;
        self.log.admin().trim(&cursor.unwrap(), digest).await.unwrap()
    }

    /// Declares the log of `db` lost at a root that covers `records` frames: an operator states that two stores of its open
    /// segment are gone. A loss keeps only what a root of the log covers.
    pub(crate) async fn lose(&self, db: Uuid, records: u64) -> LostCut {
        let database = DatabaseId::from_uuid(db);
        let (writer, cursor) = self.write(db, records).await;
        if let Some(cursor) = cursor { self.log.admin().trim(&cursor, rtdb_log::root_digest(b"lost root")).await.unwrap(); }
        let lost = self.cluster.declare_loss(self.log.as_ref(), database).await.unwrap();
        drop(writer);
        lost
    }
}

#[tokio::test]
async fn replacement_stores_can_prove_a_second_loss_on_the_same_cluster() {
    let mut fixture = TestLog::new();
    for records in [0_u64, 3] {
        let db = Uuid::from_u128(1 + u128::from(records));
        let database = DatabaseId::from_uuid(db);
        fixture.log.birth(database, rtdb_log::root_digest(b"birth")).await.unwrap();
        let loss = fixture.lose(db, records).await;
        fixture.log = fixture.cluster.log(1);
        assert_eq!(fixture.log.verify_loss(database, loss.proof()).unwrap(), loss);
        assert_eq!(loss.cursor().through(), Lsn(records));
    }
}
