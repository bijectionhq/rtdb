//! Exercise production Log over SimDisk keepers. Expected cuts and incident
//! counts are fixed by the history, independent of the client implementation.

use std::sync::Arc;
use std::time::Duration;

use logkeeper_contract::{CellId, DbId, DbRef, DomainId, EvidenceVerifier, NoRoots, NodeId, PoolId, RootFetch};
use logkeeper_testkit::conformance::{LogHarness, run_advances, run_moves};
use logkeeper::{KeeperSet, Log, LogConfig, MemoryRegisters};
use logkeeper_testkit::{MemoryKeepers, MemorySegmentKeys};

const QUIET: Duration = Duration::from_secs(1);

struct KeeperHarness {
    keepers: MemoryKeepers,
    registers: Arc<MemoryRegisters>,
    keys: Arc<MemorySegmentKeys>,
    cell: CellId,
    pool: PoolId,
}

impl KeeperHarness {
    fn new() -> Self {
        let cell = CellId::new("cell").unwrap();
        let keepers = MemoryKeepers::new(6, 3, QUIET.as_millis().try_into().unwrap()).in_cell(cell.clone()).unwrap();
        let keys = Arc::new(MemorySegmentKeys::new());
        keepers.read_keys(keys.copies());
        Self {
            keepers,
            registers: Arc::new(MemoryRegisters::new()),
            keys,
            cell,
            pool: logkeeper_testkit::test_pool("source"),
        }
    }

    fn handle(&self, n: u8, pool: PoolId, roots: Arc<dyn RootFetch>) -> Log {
        Log::new(
            self.keepers.port(self.key(n), NodeId(u128::from(n)), self.cell.clone(), pool.clone()),
            self.registers.clone(), self.keys.clone(), KeeperSet::new(self.keepers.members()),
            self.cell.clone(), pool, LogConfig::new(QUIET), self.keepers.identities(), roots,
            rtdb_log::keeper::node_ports(&rtdb_effects::system::effects()),
        ).unwrap()
    }
}

impl LogHarness for KeeperHarness {
    type Log = Log;

    fn node_with(&self, n: u8, roots: Arc<dyn RootFetch>) -> Log {
        self.handle(n, self.pool.clone(), roots)
    }

    fn node_in(&self, n: u8, pool: PoolId) -> Log {
        self.handle(n, pool, Arc::new(NoRoots))
    }

    fn outsider(&self) -> Log {
        self.node_in(254, logkeeper_testkit::test_pool("peer"))
    }

    fn stranger(&self) -> Log {
        self.handle(
            255,
            logkeeper_testkit::pool_in(DomainId::new("other-domain").unwrap(), "stranger"),
            Arc::new(NoRoots),
        )
    }

    fn db(&self, n: u128) -> DbRef {
        DbRef { cell: self.cell.clone(), pool: self.pool.clone(), db: DbId(n) }
    }

    fn quiet(&self) -> Duration {
        QUIET
    }

    fn key(&self, n: u8) -> [u8; 32] {
        [n; 32]
    }

    fn verifier(&self) -> Arc<dyn EvidenceVerifier> {
        self.keepers.identities()
    }
}

#[tokio::test(start_paused = true)]
async fn keeper_log_conforms_to_single_slot_moves() {
    run_moves(&KeeperHarness::new()).await;
}

#[tokio::test(start_paused = true)]
async fn keeper_log_conforms_to_domain_pool_feed_reads() {
    run_advances(&KeeperHarness::new()).await;
}

#[tokio::test(start_paused = true)]
async fn a_returning_quorum_cannot_serve_above_a_recorded_loss_after_restart() {
    use bytes::Bytes;
    use logkeeper_contract::{
        Birth, Ending, Head, LossEvidence, Lsn, Next, Record, Refusal, RootBasis, SealEnvelope, ServedClaim, WriteError,
    };
    use rtdb_log::served::{Revocations, node_served_log};
    use uuid::Uuid;

    let data = KeeperHarness::new();
    let db = data.db(71);
    let id = Uuid::from_u128(db.db.0);
    let client = data.node(1);
    let cold = client.birth(&db, Birth::empty(db.db, Bytes::from_static(b"initial"))).await.unwrap();
    let (hot, writer) = client.seal(SealEnvelope::new(
        &db, cold.version, Next::Hot { checkpoint: None, last_allowed: None },
    )).await.unwrap().into_parts();
    let writer = writer.unwrap();
    let segment = writer.segment().clone();
    writer.send(Lsn(1), vec![Record::plain(Bytes::from_static(b"served"), [0; 32])]).unwrap().await.unwrap();

    // A served claim must survive loss of the stores that acknowledged the data.
    let journal = KeeperHarness::new();
    let reopen = || {
        let log = Arc::new(journal.node(2));
        let served = node_served_log(journal.cell.clone(), journal.pool.clone(), log.node());
        Revocations::over(
            log.clone(), log.clone(), served, journal.verifier(), log.monotonic().clone(), logkeeper_contract::ClockBounds::DEFAULT,
        )
    };
    let process = reopen();
    let claim = ServedClaim { position: Lsn(1) };
    process.serve(id, segment.id, segment.genesis.base, claim).await.unwrap();
    let lost: Vec<_> = segment.members()[..2].iter().map(|member| member.keeper).collect();
    let declare = |keepers| SealEnvelope::new(&db, hot.version, Next::End(Ending::Lost {
        evidence: LossEvidence { keepers, statement: Bytes::from_static(b"terminated") },
        durable: None, successor: None,
    }));
    for keeper in &lost { data.keepers.stop(*keeper); }
    assert!(matches!(client.seal(declare(vec![lost[0]])).await, Err(WriteError::Definite(Refusal::UnprovenLoss))));
    assert_eq!(client.head(&db).await.unwrap().unwrap(), hot);
    let ended = client.seal(declare(lost.clone())).await.unwrap().into_head();
    let Head::End { end: Lsn(0), basis: RootBasis::Lost { certificate, .. }, .. } = &ended.value
    else { panic!("loss before any checkpoint must return to the empty birth") };
    certificate.verify(&segment, hot.version, data.verifier().now()).unwrap();
    process.settle(&db, &ended.value);
    assert!(process.raised().is_empty());
    process.settle_owed(&client).await.unwrap();
    let raised = process.raised();
    assert_eq!(raised.len(), 1);
    assert_eq!((raised[0].segment, raised[0].claim.position, raised[0].frontier), (segment.id, Lsn(1), Lsn(0)));
    drop(process);

    for keeper in lost { data.keepers.restart(keeper); }
    for member in journal.keepers.members() { journal.keepers.crash(member.keeper); }
    tokio::time::sleep(QUIET * 2).await;
    let restarted = reopen();
    assert!(restarted.open().await.unwrap().is_empty());
    let observed = data.node(3).head(&db).await.unwrap().unwrap();
    assert_eq!(observed, ended);
    restarted.settle(&db, &observed.value);
    restarted.settle_owed(&client).await.unwrap();
    let refused = restarted.serve(id, segment.id, segment.genesis.base, claim).await.unwrap_err();
    assert_eq!(refused.code, rtdb_log::errors::REFUSED_FORBIDDEN);
    assert_eq!(restarted.raised(), raised);
}
