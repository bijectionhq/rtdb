//! Exercise production Log over SimDisk keepers. Expected cuts and incident
//! counts are fixed by the history, independent of the client implementation.

use std::sync::Arc;
use std::time::Duration;

use logkeeper_contract::{ClusterId, EvidenceVerifier, GroupId, LogId, LogRef, NodeId, ScopeId};
use logkeeper_testkit::conformance::{LogHarness, run_advances, run_moves};
use logkeeper::{KeeperSet, Log, LogConfig, MemoryRegisters};
use logkeeper_testkit::{MemoryKeepers, MemorySegmentKeys};

const QUIET: Duration = Duration::from_secs(1);

struct KeeperHarness {
    keepers: MemoryKeepers,
    registers: Arc<MemoryRegisters>,
    keys: Arc<MemorySegmentKeys>,
    cluster: ClusterId,
    group: GroupId,
}

impl KeeperHarness {
    fn new() -> Self {
        let cluster = ClusterId::new("cell").unwrap();
        let keepers = MemoryKeepers::new(6, 3, QUIET.as_millis().try_into().unwrap()).in_cluster(cluster.clone()).unwrap();
        let keys = Arc::new(MemorySegmentKeys::new());
        keepers.read_keys(keys.copies());
        Self {
            keepers,
            registers: Arc::new(MemoryRegisters::new()),
            keys,
            cluster,
            group: logkeeper_testkit::test_group("source"),
        }
    }

    fn handle(&self, n: u8, group: GroupId) -> Log {
        Log::new(
            self.keepers.port(self.key(n), NodeId(u128::from(n)), self.cluster.clone(), group.clone()),
            self.registers.clone(), self.keys.clone(), KeeperSet::new(self.keepers.members()),
            self.cluster.clone(), group, LogConfig::new(QUIET), self.keepers.identities(),
            rtdb_log::keeper::node_ports(&rtdb_effects::system::effects()),
        ).unwrap()
    }
}

impl LogHarness for KeeperHarness {
    type Log = Log;

    fn node(&self, n: u8) -> Log {
        self.handle(n, self.group.clone())
    }

    fn node_in(&self, n: u8, group: GroupId) -> Log {
        self.handle(n, group)
    }

    fn outsider(&self) -> Log {
        self.node_in(254, logkeeper_testkit::test_group("peer"))
    }

    fn stranger(&self) -> Log {
        self.handle(255, logkeeper_testkit::group_in(ScopeId::new("other-domain").unwrap(), "stranger"))
    }

    fn log_ref(&self, n: u128) -> LogRef {
        LogRef { cluster: self.cluster.clone(), owner: self.group.clone(), log: LogId(n) }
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
        Birth, EndCause, Ending, Head, LossEvidence, Lsn, Next, Record, Refusal, SealEnvelope, WriteError, root_digest,
    };
    use rtdb_log::{log_address, served::{LogDomain, node_served_log}};
    use rtdb_served::served::{ClaimDomain, Failure, Revocations, ServedClaim};
    use rtdb_domain::placement::DbRef;

    struct Harness;
    impl ClaimDomain for Harness {
        type Checked<'a> = (&'a DbRef, &'a Head);
        fn checked<'a>(checked: Self::Checked<'a>) -> (&'a DbRef, &'a Head) { checked }
        fn address(db: &DbRef) -> logkeeper_contract::LogRef { LogDomain::address(db) }
        fn failure(error: Failure) -> rtdb_value::error::Anomaly { LogDomain::failure(error) }
    }

    let data = KeeperHarness::new();
    let log = data.log_ref(71);
    let db = log_address::database(&log).unwrap();
    let client = data.node(1);
    let cold = client.birth(&log, Birth::empty(log.log, root_digest(b"initial"))).await.unwrap();
    let (hot, writer) = client.seal(SealEnvelope::new(
        &log, cold.version, Next::Open { checkpoint: None, last_allowed: None },
    )).await.unwrap().into_parts();
    let writer = writer.unwrap();
    let segment = writer.segment().clone();
    writer.send(Lsn(1), vec![Record::new(Bytes::from_static(b"served"), [0; 32])]).unwrap().await.unwrap();

    // A served claim must survive loss of the stores that acknowledged the data.
    let journal = KeeperHarness::new();
    let place = log_address::database(&journal.log_ref(0)).unwrap().scope();
    let reopen = || {
        let log = Arc::new(journal.node(2));
        let served = node_served_log(place.cell.clone(), place.pool.clone(), log.node());
        Revocations::<Harness>::over(
            log.clone(), log.clone(), served, journal.verifier(), log.monotonic().clone(), logkeeper_contract::ClockBounds::DEFAULT,
        )
    };
    let process = reopen();
    let claim = ServedClaim { position: Lsn(1) };
    process.serve(db.db, segment.id, segment.genesis.base, claim).await.unwrap();
    let lost: Vec<_> = segment.members()[..2].iter().map(|member| member.keeper).collect();
    let declare = |keepers| SealEnvelope::new(&log, hot.version, Next::End(Ending::Lost {
        evidence: LossEvidence { keepers, statement: Bytes::from_static(b"terminated") },
        durable: None,
    }));
    for keeper in &lost { data.keepers.stop(*keeper); }
    assert!(matches!(client.seal(declare(vec![lost[0]])).await, Err(WriteError::Definite(Refusal::UnprovenLoss))));
    assert_eq!(client.head(&log).await.unwrap().unwrap(), hot);
    let ended = client.seal(declare(lost.clone())).await.unwrap().into_head();
    let Head::Ended { cause: EndCause::Lost { certificate, .. }, .. } = &ended.value
    else { panic!("a declared loss ends the log as lost") };
    assert_eq!(ended.value.recorded(), Lsn(0), "nothing before a checkpoint is durable");
    certificate.verify(&segment, hot.version, data.verifier().now()).unwrap();
    process.settle((&db, &ended.value));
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
    let observed = data.node(3).head(&log).await.unwrap().unwrap();
    assert_eq!(observed, ended);
    restarted.settle((&db, &observed.value));
    restarted.settle_owed(&client).await.unwrap();
    let refused = restarted.serve(db.db, segment.id, segment.genesis.base, claim).await.unwrap_err();
    assert_eq!(refused.code, rtdb_log::errors::REFUSED_FORBIDDEN);
    assert_eq!(restarted.raised(), raised);
}
