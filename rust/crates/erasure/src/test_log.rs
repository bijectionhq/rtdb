//! The log under the tests of this crate.
//!
//! The log is the real client over a Logkeeper cluster in this process. A test sets only the time that a round proves.

use std::{sync::{Arc, atomic::{AtomicU64, Ordering}}, time::Duration};

use futures::future::BoxFuture;
use logkeeper::{
    Admin, ClusterId, KeeperId, Log, LogBackend, LogConfig, LogId, LogReader, LogRef, LogWriter, Refusal, ScopeId, StoreDestructionAuthority,
    StoreIncarnation, TrustedTime,
};
use logkeeper_contract::Signer;
use logkeeper_proto::{HeadReads, StoreDestroyed};
use logkeeper_testkit::{Node, TestCluster};
use rtdb_log::{Adapter, AppendBatch, AppendOutcome, DurableRoot, Frame, LogCursor, LostCut, RtdbLog, Writer};
use rtdb_storage_encoding::coord::{Cut, DatabaseId, Lsn};
use uuid::Uuid;

/// How much later than the proven time it can be when a round starts.
const UNCERTAINTY_US: u64 = 2 * rtdb_domain::lapse::ClockBounds::DEFAULT.max_ahead_us;

/// Sets the earliest time that a round proves.
#[derive(Clone, Default)]
pub(crate) struct ProvenTime(Arc<AtomicU64>);

impl ProvenTime {
    pub(crate) fn set(&self, micros: i64) { self.0.store(micros.try_into().unwrap(), Ordering::SeqCst); }
}

struct Timed {
    log: Log,
    time: ProvenTime,
}

impl LogBackend for Timed {
    fn client(&self) -> &Log { &self.log }

    fn trusted_time(&self) -> BoxFuture<'_, Result<TrustedTime, Refusal>> {
        let bound_us = self.time.0.load(Ordering::SeqCst);
        Box::pin(async move { Ok(TrustedTime { bound_us, skew_us: UNCERTAINTY_US }) })
    }

    fn log_ref_of(&self, id: LogId) -> LogRef { self.log.log_ref_of(id) }
    fn reader(&self) -> LogReader { LogBackend::reader(&self.log) }
    fn writer(&self) -> LogWriter { LogBackend::writer(&self.log) }
    fn admin(&self) -> Admin { LogBackend::admin(&self.log) }
}

struct Operator(Signer);

impl StoreDestructionAuthority for Operator {
    fn statement<'a>(
        &'a self, cluster: &'a ClusterId, _scope: &'a ScopeId, keeper: KeeperId, store: StoreIncarnation,
    ) -> BoxFuture<'a, Result<Vec<u8>, Refusal>> {
        Box::pin(async move { Ok(StoreDestroyed::sign(cluster.clone(), keeper, store, &self.0).bytes()) })
    }
}

fn operator() -> Signer { Signer::from_seed(&[45; 32]) }

pub(crate) struct TestLog {
    cluster: TestCluster,
    client: Log,
    pub(crate) time: ProvenTime,
    pub(crate) log: Arc<dyn RtdbLog>,
}

impl TestLog {
    pub(crate) fn new() -> Self {
        let mut config = LogConfig::new(Duration::from_secs(1));
        config.operator_key = Some(operator().public_key());
        let cluster = TestCluster::builder().config(config).build();
        let client = cluster.log(Node(0));
        let time = ProvenTime::default();
        let log = Arc::new(Adapter::bind(Timed { log: client.clone(), time: time.clone() }));
        Self { cluster, client, time, log }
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
        let name = self.client.log_ref_of(LogId(db.as_u128()));
        let head = self.client.head(&name).await.unwrap().unwrap();
        let segment = head.value.segment().unwrap().clone();
        let operated = self.client.clone().with_operator(Arc::new(Operator(operator()))).unwrap();
        let destroyed: Vec<_> = segment.members().iter().take(2).cloned().collect();
        for member in &destroyed {
            let replica = self.cluster.replicas().find(|replica| self.cluster.keeper_id(*replica) == member.keeper).unwrap();
            self.cluster.crash(replica);
            operated.declare_store_destroyed(&name.owner.scope, member.keeper, member.store).await.unwrap();
        }
        let lost = self.log.admin().declare_loss(database).await.unwrap();
        drop(writer);
        for replica in self.cluster.replicas() {
            if !self.cluster.is_up(replica) { self.cluster.wipe(replica); }
        }
        lost
    }
}
