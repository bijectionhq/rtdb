use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use bijection_effects::{Monotonic, Pause, Tick};
use futures::FutureExt;
use logkeeper_testkit::{Node, TestCluster};
use rtdb_cell_registers::probe::NodeProbe;
use rtdb_domain::time::{TimeOracle, TimeWindow};
use rtdb_log::{
    Adapter, Admin, AppendBatch, AppendOutcome, Claim, CommitProof, CommitStream, DurableRoot, Frame, Frames, LogCursor, LostCut,
    MutationError, RtdbLog, Settlement, SourceId, State, StorageRefusal, VerifiedAppend, WriteReadiness, Writer, root_digest,
};
use rtdb_served::served::Revocations;
use rtdb_storage_encoding::coord::{Cut, DatabaseId, Lsn};

const JOURNAL: DatabaseId = DatabaseId([7; 16]);

fn journal(cluster: &TestCluster, node: u16) -> Revocations {
    Revocations::new(JOURNAL, Arc::new(Adapter::bind(cluster.log(Node(node.into())))))
}

struct Committed {
    packet: AppendBatch,
    receipt: VerifiedAppend,
}

/// The first committed position of a new database.
async fn commit(cluster: &TestCluster, db: DatabaseId) -> Committed {
    let log = Adapter::bind(cluster.log(Node(2)));
    log.birth(db, root_digest(b"birth")).await.unwrap();
    let writer = log.open_writer(db).await.unwrap();
    let generation = writer.generation();
    let frame = Frame { cut: Cut::new(db.0, 1), epoch: generation.epoch(), body: "served".into() };
    let packet = AppendBatch::new(Lsn(1), &[frame]).unwrap();
    let AppendOutcome::Committed(receipt) = writer.append_on(generation, packet.clone()).await else {
        panic!("a new writer must commit at its first position")
    };
    Committed { packet, receipt }
}

#[tokio::test]
async fn openings_at_once_share_one_writer_until_a_later_process_takes_the_journal() {
    let cluster = TestCluster::builder().build();
    let served = journal(&cluster, 0);
    let (first, second) = tokio::join!(served.open(), served.open());
    first.unwrap();
    second.unwrap();
    let one = commit(&cluster, DatabaseId([1; 16])).await;
    served.serve(&one.packet, &one.receipt).await.unwrap();

    let next = journal(&cluster, 1);
    next.open().await.unwrap();
    assert_eq!(next.open_databases(), served.open_databases(), "the claim was recorded before it was served");
    let two = commit(&cluster, DatabaseId([2; 16])).await;
    assert!(served.serve(&two.packet, &two.receipt).await.is_err(), "the journal has another writer");
    next.serve(&two.packet, &two.receipt).await.unwrap();
}

#[tokio::test]
async fn a_claim_cut_off_in_its_append_serves_nothing_until_the_journal_was_replayed() {
    let cluster = TestCluster::builder().build();
    let served = journal(&cluster, 0);
    served.open().await.unwrap();
    let db = DatabaseId([1; 16]);
    let Committed { packet, receipt } = commit(&cluster, db).await;

    for replica in cluster.replicas() { cluster.partition(Node(0), replica); }
    assert!(!matches!(served.serve(&packet, &receipt).now_or_never(), Some(Ok(()))));
    cluster.heal_all();
    assert!(served.serve(&packet, &receipt).await.is_err(), "nobody knows whether the claim was recorded");
    assert!(served.open_databases().is_empty());

    served.open().await.unwrap();
    served.serve(&packet, &receipt).await.unwrap();
    assert_eq!(served.open_databases(), [db.uuid()]);
}

#[tokio::test]
async fn a_settlement_and_a_claim_at_once_leave_one_history_that_replays() {
    let cluster = TestCluster::builder().build();
    let served = journal(&cluster, 0);
    served.open().await.unwrap();
    let (ended, open, late) = (DatabaseId([1; 16]), DatabaseId([2; 16]), DatabaseId([3; 16]));
    for db in [ended, open] {
        let Committed { packet, receipt } = commit(&cluster, db).await;
        served.serve(&packet, &receipt).await.unwrap();
    }
    Adapter::bind(cluster.log(Node(1))).admin().retire_log(ended).await.unwrap();

    let Committed { packet, receipt } = commit(&cluster, late).await;
    let (settled, claimed) = tokio::join!(served.settle_owed(), served.serve(&packet, &receipt));
    settled.unwrap();
    claimed.unwrap();
    assert_eq!(served.open_databases(), [open.uuid(), late.uuid()]);

    let next = journal(&cluster, 1);
    next.open().await.unwrap();
    assert_eq!(next.open_databases(), served.open_databases());
}

/// A clock that a test moves. It never wakes anybody.
struct HandClock {
    origin: Tick,
    seconds: AtomicU64,
}

impl HandClock {
    fn advance(&self, seconds: u64) { self.seconds.fetch_add(seconds, SeqCst); }
    fn elapsed(&self) -> Duration { Duration::from_secs(self.seconds.load(SeqCst)) }
}

impl Monotonic for HandClock {
    fn now(&self) -> Tick { self.origin.saturating_add(self.elapsed()) }
    fn sleep_until(&self, _: Tick) -> Pause<'_> { Box::pin(std::future::pending()) }
    fn yield_now(&self) -> Pause<'_> { Box::pin(async {}) }
    fn cooperate(&self) -> Pause<'_> { Box::pin(async {}) }
    fn through_suspend(&self) -> Option<Duration> { Some(self.elapsed()) }
}

/// The log of a cluster whose keepers are found ready, or not, as a test says.
struct Probed {
    log: Adapter,
    ready: AtomicBool,
    probes: AtomicUsize,
}

impl TimeOracle for Probed {
    fn time_window(&self) -> Pin<Box<dyn Future<Output = rtdb_value::error::Result<TimeWindow>> + Send + '_>> { self.log.time_window() }
}

#[async_trait::async_trait]
impl RtdbLog for Probed {
    async fn readiness(&self) -> WriteReadiness {
        self.probes.fetch_add(1, SeqCst);
        tokio::task::yield_now().await;
        let keepers = if self.ready.load(SeqCst) { Ok(()) } else { Err(StorageRefusal::Transient) };
        WriteReadiness { keepers, heads: Ok(()), keys: Ok(()) }
    }

    async fn birth(&self, db: DatabaseId, digest: [u8; 32]) -> Result<(), MutationError> { self.log.birth(db, digest).await }
    async fn open_writer(&self, db: DatabaseId) -> Result<Writer, MutationError> { self.log.open_writer(db).await }
    async fn adopt(&self, db: DatabaseId) -> Result<Writer, MutationError> { self.log.adopt(db).await }
    async fn state(&self, db: DatabaseId) -> Result<Option<State>, StorageRefusal> { self.log.state(db).await }
    async fn tip(&self, db: DatabaseId) -> Result<Lsn, StorageRefusal> { self.log.tip(db).await }
    async fn durable_root(&self, db: DatabaseId) -> Result<Option<DurableRoot>, StorageRefusal> { self.log.durable_root(db).await }
    async fn settle(&self, claim: &Claim) -> Result<Settlement, StorageRefusal> { self.log.settle(claim).await }

    fn read(&self, db: DatabaseId, first: Lsn, through: Lsn) -> Result<Frames, StorageRefusal> { self.log.read(db, first, through) }
    fn verify_commit_proof(&self, db: DatabaseId, proof: &CommitProof) -> Result<LogCursor, StorageRefusal> { self.log.verify_commit_proof(db, proof) }
    fn verify_payloads(&self, batch: &AppendBatch, proof: &CommitProof) -> Result<LogCursor, StorageRefusal> { self.log.verify_payloads(batch, proof) }
    fn verify_loss(&self, db: DatabaseId, proof: &CommitProof) -> Result<LostCut, StorageRefusal> { self.log.verify_loss(db, proof) }
    fn commits(&self, source: SourceId) -> CommitStream { self.log.commits(source) }
    fn admin(&self) -> Admin { self.log.admin() }
}

#[tokio::test]
async fn a_probe_that_failed_answers_for_a_minute_and_leaves_the_node_serving() {
    let cluster = TestCluster::builder().build();
    let log = Arc::new(Probed { log: Adapter::bind(cluster.log(Node(0))), ready: AtomicBool::new(true), probes: AtomicUsize::new(0) });
    let served = Arc::new(Revocations::new(JOURNAL, log.clone()));
    let clock = Arc::new(HandClock { origin: rtdb_effects::system::monotonic().now(), seconds: AtomicU64::new(0) });
    let probe = NodeProbe::new(log.clone(), served.clone(), clock.clone());
    assert!(probe.ask().await.is_err(), "its own served log is not open");
    served.open().await.unwrap();

    let (first, second) = tokio::join!(probe.ask(), probe.ask());
    first.unwrap();
    second.unwrap();
    assert_eq!(log.probes.load(SeqCst), 1, "one question at a time asks the keepers");

    log.ready.store(false, SeqCst);
    clock.advance(60);
    assert!(probe.ask().await.is_err());
    log.ready.store(true, SeqCst);
    clock.advance(59);
    assert!(probe.ask().await.is_err(), "the failed probe still answers");
    assert_eq!(log.probes.load(SeqCst), 2);
    clock.advance(1);
    probe.ask().await.unwrap();
    assert_eq!(log.probes.load(SeqCst), 3);
    assert!(served.works());
}
