use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use bijection_effects::Monotonic;
use futures::FutureExt;
use rtdb_cell_membership::membership::{Membership, PoolView};
use rtdb_cell_registers::probe::{PeerProbes, Word};
use rtdb_cell_registers::records::{MemberRecord, MemberRole};
use rtdb_cell_registers::registers::Registers;
use rtdb_domain::placement::PoolId;
use rtdb_domain::time::{TimeOracle, TimeWindow};
use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
use rtdb_log::{
    AppendBatch, Claim, CommitProof, CommitStream, DurableRoot, Frames, LogCursor, LostCut, MutationError, Settlement, State,
    WriteReadiness, Writer,
};
use rtdb_storage_encoding::coord::DatabaseId;
use tokio_util::sync::CancellationToken;

use super::*;

const ENDED: &str = "00000000-0000-0000-0000-000000000007";

/// The head store refuses each look, or never answers one.
struct NoHeads {
    answers: bool,
    looks: AtomicUsize,
}

impl NoHeads {
    fn that_answer(answers: bool) -> Arc<Self> { Arc::new(Self { answers, looks: AtomicUsize::new(0) }) }
}

impl TimeOracle for NoHeads {
    fn time_window(&self) -> Pin<Box<dyn Future<Output = Result<TimeWindow>> + Send + '_>> {
        Box::pin(async { Err(StorageRefusal::Transient.anomaly()) })
    }
}

#[async_trait::async_trait]
impl RtdbLog for NoHeads {
    async fn readiness(&self) -> WriteReadiness {
        let refused = || Err(StorageRefusal::Transient);
        WriteReadiness { keepers: refused(), heads: refused(), keys: refused() }
    }

    async fn state(&self, _: DatabaseId) -> std::result::Result<Option<State>, StorageRefusal> {
        self.looks.fetch_add(1, SeqCst);
        if self.answers { Err(StorageRefusal::Transient) } else { std::future::pending().await }
    }

    async fn birth(&self, _: DatabaseId, _: [u8; 32]) -> std::result::Result<(), MutationError> { Err(MutationError::Unknown) }
    async fn open_writer(&self, _: DatabaseId) -> std::result::Result<Writer, MutationError> { Err(MutationError::Unknown) }
    async fn adopt(&self, _: DatabaseId) -> std::result::Result<Writer, MutationError> { Err(MutationError::Unknown) }
    async fn tip(&self, _: DatabaseId) -> std::result::Result<Lsn, StorageRefusal> { Err(StorageRefusal::Transient) }
    async fn durable_root(&self, _: DatabaseId) -> std::result::Result<Option<DurableRoot>, StorageRefusal> { Err(StorageRefusal::Transient) }
    async fn settle(&self, _: &Claim) -> std::result::Result<Settlement, StorageRefusal> { Err(StorageRefusal::Transient) }

    fn read(&self, _: DatabaseId, _: Lsn, _: Lsn) -> std::result::Result<Frames, StorageRefusal> { Err(StorageRefusal::Transient) }
    fn verify_commit_proof(&self, _: DatabaseId, _: &CommitProof) -> std::result::Result<LogCursor, StorageRefusal> { Err(StorageRefusal::Invalid) }
    fn verify_payloads(&self, _: &AppendBatch, _: &CommitProof) -> std::result::Result<LogCursor, StorageRefusal> { Err(StorageRefusal::Invalid) }
    fn verify_loss(&self, _: DatabaseId, _: &CommitProof) -> std::result::Result<LostCut, StorageRefusal> { Err(StorageRefusal::Invalid) }
    fn commits(&self, _: SourceId) -> CommitStream { unreachable!("no loop of a node reads commits") }
    fn admin(&self) -> Admin { unreachable!("no log is retired before its state was read") }
}

fn effects() -> DeterministicEffects { DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap() }

/// A served log whose first open was refused.
async fn broken() -> Arc<Revocations> {
    let served = Arc::new(Revocations::new(DatabaseId([7; 16]), NoHeads::that_answer(true)));
    assert!(served.open().await.is_err());
    assert!(served.broken().is_some());
    served
}

async fn watch(clock: &Arc<dyn Monotonic>) -> Arc<ServedLogWatch> {
    Arc::new(ServedLogWatch::new("node".into(), broken().await, Arc::clone(clock)))
}

fn stopped() -> CancellationToken {
    let stop = CancellationToken::new();
    stop.cancel();
    stop
}

#[test]
fn a_watch_tells_of_a_break_only_once_it_lasted_and_looks_until_it_is_stopped() {
    let det = effects();
    let clock = Arc::clone(det.effects().monotonic());
    det.block_on(async {
        let watch = watch(&clock).await;
        assert!(watch.run(stopped()).now_or_never().is_some(), "a stop goes before the next look");

        let stop = CancellationToken::new();
        let node = async {
            clock.sleep(Duration::from_secs(62)).await;
            assert!(watch.told_break().is_none(), "the first look was after 5 seconds");
            clock.sleep(Duration::from_secs(5)).await;
            assert!(watch.told_break().is_some_and(|(_, lasted)| lasted >= Duration::from_secs(60)));
            stop.cancel();
        };
        tokio::join!(watch.run(stop.clone()), node);
    });
}

/// How many peers were asked. Each one had the keepers take a segment just now, or says nothing.
struct Peers {
    took: bool,
    asked: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl PeerProbes for Peers {
    async fn ask(&self, _: u8) -> Word {
        self.asked.fetch_add(1, SeqCst);
        if self.took { Word::Took(Duration::ZERO) } else { Word::None }
    }
}

struct Exit {
    leaving: Leaving,
    asked: Arc<AtomicUsize>,
    left: Arc<AtomicUsize>,
}

fn exit(det: &DeterministicEffects, watch: &Arc<ServedLogWatch>, took: bool) -> Exit {
    let (asked, left) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let leaves = Arc::clone(&left);
    let leaving = Leaving {
        watch: Arc::clone(watch),
        probes: Box::new(Peers { took, asked: Arc::clone(&asked) }),
        records: Registers::in_memory().control_records(),
        pool: Pool::new("pool"),
        node: NodeId::new("node"),
        wall: Arc::clone(det.effects().wall()),
        stop: Box::new(move || {
            leaves.fetch_add(1, SeqCst);
            async {}.boxed()
        }),
    };
    Exit { leaving, asked, left }
}

#[test]
fn a_node_leaves_once_when_a_peer_shows_that_only_its_own_log_is_lost() {
    let det = effects();
    let clock = Arc::clone(det.effects().monotonic());
    det.block_on(async {
        let watch = watch(&clock).await;
        let Exit { leaving, asked, left } = exit(&det, &watch, true);
        assert!(leaving.run(stopped()).now_or_never().is_some(), "a stop goes before the next try");
        assert_eq!((asked.load(SeqCst), left.load(SeqCst)), (0, 0));

        let stop = CancellationToken::new();
        let leaves = async {
            leaving.run(stop.clone()).await;
            assert!(!stop.is_cancelled(), "the loop ended by itself");
            stop.cancel();
        };
        tokio::join!(watch.run(stop.clone()), leaves);
        assert_eq!((asked.load(SeqCst), left.load(SeqCst)), (1, 1));
    });
}

#[test]
fn a_node_whose_peers_say_nothing_stays_and_tries_until_it_is_stopped() {
    let det = effects();
    let clock = Arc::clone(det.effects().monotonic());
    det.block_on(async {
        let watch = watch(&clock).await;
        let Exit { leaving, asked, left } = exit(&det, &watch, false);
        let stop = CancellationToken::new();
        let node = async {
            clock.sleep(Duration::from_secs(270)).await;
            stop.cancel();
        };
        tokio::join!(watch.run(stop.clone()), leaving.run(stop.clone()), node);
        assert_eq!(asked.load(SeqCst), 3 * usize::from(give_up::ASKED), "the tries after 2, 3 and 4 minutes");
        assert_eq!(left.load(SeqCst), 0);
    });
}

/// The one pool of these tests, over one log.
struct OnePool(Arc<NoHeads>);

#[async_trait::async_trait]
impl Directory for OnePool {
    async fn connect(&self, _: &Scope) -> Result<Arc<dyn RtdbLog>> { Ok(Arc::clone(&self.0) as Arc<dyn RtdbLog>) }
    async fn sources(&self, _: &Scope) -> Result<KeeperRoster> { Ok(KeeperRoster { keepers: Vec::new(), complete: true }) }
}

fn member(node: &NodeId) -> MemberRecord {
    MemberRecord {
        node: node.clone(),
        instance: Default::default(),
        revision: None,
        zone: "a".into(),
        role: MemberRole::Node {
            writer_key: [0xaa; 32], addr: "[::1]:7000".into(), client: None, serves_cache: false, cache: None,
            schemas: Default::default(), draining: false,
        },
        expires_at_millis: i64::MAX,
        utilization: 0.0,
        writer_append_capacity: None,
        placement_load: None,
        evidence: None,
    }
}

#[test]
fn a_stop_ends_a_pass_that_waits_for_an_ended_nodes_log_and_the_row_stays() {
    let det = effects();
    let clock = Arc::clone(det.effects().monotonic());
    det.block_on(async {
        let (pool, own, ended) = (Pool::new("pool"), NodeId::new("own"), NodeId::new(ENDED));
        let records = Registers::in_memory().control_records();
        records.record_served_log(&pool, &ended).await.unwrap();
        let membership = Arc::new(Membership::default());
        membership.install_fixture(&pool, None, PoolView::published(&pool, 1, 0, i64::MAX, vec![member(&own)]));
        let scope = Scope {
            cell: "cell".to_owned().try_into().unwrap(),
            pool: PoolId::new("domain".to_owned().try_into().unwrap(), "pool".to_owned().try_into().unwrap()),
        };
        let heads = NoHeads::that_answer(false);
        let logs = PoolCustody::connect(
            scope, Arc::new(OnePool(Arc::clone(&heads))), records.clone(), Arc::clone(&clock), Arc::new(ParentRoots::cached()),
        ).await.unwrap();
        let settler = EndedNodes {
            logs: Arc::new(logs), records: records.clone(), membership, cell: Cell::new("cell"), pool: pool.clone(), node: own,
            wall: Arc::clone(det.effects().wall()), clock: Arc::clone(&clock),
        };

        let stop = CancellationToken::new();
        let node = async {
            // The first pass sees the node after a minute, and it has to be gone for ten.
            clock.sleep(Duration::from_secs(650)).await;
            assert_eq!(heads.looks.load(SeqCst), 0);
            clock.sleep(Duration::from_secs(20)).await;
            assert_eq!(heads.looks.load(SeqCst), 1);
            stop.cancel();
            clock.now()
        };
        let ends = async {
            settler.run(stop.clone()).await;
            clock.now()
        };
        let (stopped_at, ended_at) = tokio::join!(node, ends);
        assert_eq!(stopped_at, ended_at, "the step that waits has 60 seconds, and the stop does not wait for them");
        assert_eq!(records.served_log_nodes(&pool).await.unwrap(), [ended]);
    });
}
