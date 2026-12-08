use std::sync::Arc;
use std::time::Duration;

use logkeeper_contract::{Head, HeadVersion, Next};
use rtdb_cell::PoolLogs;
use rtdb_cell::decide::{LossEvidence, Outcome};
use rtdb_cell::lifecycle::{CellLifecycle, LifecycleLogs, Options, Timing};
use rtdb_log::PoolLog;
use rtdb_cell::records::NameRecord;
use rtdb_store::register::{Cell, Db, NodeId, Pool};
use rtdb_store::PutOutcome;
#[allow(dead_code)]
mod support;

use support::cell::{FakeStorage, SharedLog, evidence, key, registers};

const QUIET_MS: u64 = 100;

struct OnePool(PoolLog);

impl PoolLogs for OnePool {
    fn of(&self, _: &Pool) -> rtdb_value::error::Result<PoolLog> { Ok(self.0.clone()) }
}

fn loss_lifecycle(shared: &SharedLog, effects: &rtdb_effects::Effects) -> (Arc<CellLifecycle>, PoolLog) {
    let storage = Arc::new(FakeStorage::default());
    let pool = Pool::new("p");
    let writer = shared.as_writer(key(1)).pool_log(&pool, &storage);
    let mut operator = shared.as_writer(key(2)).pool_log(&pool, &storage);
    operator.limits = rtdb_log::CellLimits::from_quiet_ms(QUIET_MS, 4096, 1024);
    let options = Options {
        cell: Cell::new("c"), pool, node: NodeId::new("operator"), me: key(2), timing: Timing::default(), history_policy: rtdb_cell::records::HistoryPolicy::default(),
    };
    let lifecycle = CellLifecycle::new(
        registers(), LifecycleLogs { pools: Arc::new(OnePool(operator)), parent_roots: None }, storage.lifecycle_ports(),
        options, Arc::clone(effects.monotonic()), Arc::clone(effects.wall()),
    ).unwrap();
    (lifecycle, writer)
}

async fn lost_database(
    shared: &SharedLog, lifecycle: &CellLifecycle, writer: &PoolLog, name: &str, with_birth_root: bool,
) -> (Db, HeadVersion, LossEvidence) {
    let db = if with_birth_root {
        let Outcome::Created { db } = lifecycle.create(name, Duration::from_secs(60)).await.unwrap() else {
            panic!("expected a database with a birth root");
        };
        db
    } else {
        let db = Db(uuid::Uuid::new_v4());
        let log = writer.database(db.0);
        log.heads.birth(&log.db, logkeeper_contract::Birth::empty(log.db.db, bytes::Bytes::from_static(b"empty"))).await.unwrap();
        let bound = lifecycle.registers().control_records().put_name(lifecycle.pool(), name, None, &NameRecord::bound(db)).await.unwrap();
        assert!(matches!(bound, PutOutcome::Applied(_)));
        db
    };
    let log = writer.database(db.0);
    let cold = log.head().await.unwrap();
    let hot = log.heads.seal(&log.db, cold.version, Next::Hot { checkpoint: None }).await.unwrap();
    let segment = hot.head().value.segment().unwrap();
    shared.lose_quorum(segment.id);
    let evidence = LossEvidence {
        keepers: segment.genesis.members[..2].iter().map(|member| member.keeper.0).collect(),
        ..evidence()
    };
    (db, hot.head().version, evidence)
}

fn deterministic<T>(f: impl FnOnce(rtdb_effects::Effects) -> std::pin::Pin<Box<dyn std::future::Future<Output = T>>>) -> T {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(0),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(f(effects))
}

#[test]
fn a_declared_loss_waits_out_the_segment_head_lease() {
    deterministic(|effects| Box::pin(async move {
        let shared = SharedLog::default();
        let (lifecycle, writer) = loss_lifecycle(&shared, &effects);
        let (db, version, evidence) = lost_database(&shared, &lifecycle, &writer, "lost", false).await;
        let successor = Db(uuid::Uuid::new_v4());
        let mut loss = std::pin::pin!(lifecycle.prepare_loss("lost", &evidence, successor));
        assert!(tokio::time::timeout(Duration::from_millis(QUIET_MS - 1), &mut loss).await.is_err());
        let log = writer.database(db.0);
        assert_eq!(log.head().await.unwrap().version, version);

        assert_eq!(loss.await.unwrap(), (Outcome::Gone, None));
        assert!(matches!(log.head().await.unwrap().value, Head::End { .. }));
    }));
}

#[test]
fn a_declared_loss_leaves_the_database_turn_available_to_wake() {
    deterministic(|effects| Box::pin(async move {
        let shared = SharedLog::default();
        let (lifecycle, writer) = loss_lifecycle(&shared, &effects);
        let (db, _, evidence) = lost_database(&shared, &lifecycle, &writer, "lost", true).await;
        let successor = Db(uuid::Uuid::new_v4());
        assert_eq!(lifecycle.prepare_loss("lost", &evidence, successor).await.unwrap().0, Outcome::Created { db: successor });

        let mut loss = std::pin::pin!(lifecycle.seal_loss("lost", &evidence, successor));
        let step = Duration::from_millis(20);
        assert!(tokio::time::timeout(step, &mut loss).await.is_err());
        assert_eq!(tokio::time::timeout(step, lifecycle.wake(db, false)).await.unwrap().unwrap(), Outcome::Redirect { writer: key(1) });
        assert_eq!(loss.await.unwrap(), Outcome::Created { db: successor });
    }));
}

#[test]
fn a_declared_loss_waits_concurrently_with_another_databases_loss() {
    deterministic(|effects| Box::pin(async move {
        let shared = SharedLog::default();
        let (lifecycle, writer) = loss_lifecycle(&shared, &effects);
        let (_, _, earlier_evidence) = lost_database(&shared, &lifecycle, &writer, "earlier", false).await;
        let (_, _, later_evidence) = lost_database(&shared, &lifecycle, &writer, "later", false).await;
        let mut earlier = std::pin::pin!(lifecycle.prepare_loss("earlier", &earlier_evidence, Db(uuid::Uuid::new_v4())));
        assert!(tokio::time::timeout(Duration::from_millis(40), &mut earlier).await.is_err());
        let mut later = std::pin::pin!(lifecycle.prepare_loss("later", &later_evidence, Db(uuid::Uuid::new_v4())));
        assert!(tokio::time::timeout(Duration::from_millis(40), &mut later).await.is_err());

        assert_eq!(tokio::time::timeout(Duration::from_millis(30), &mut earlier).await.unwrap().unwrap(), (Outcome::Gone, None));
        assert!(tokio::time::timeout(Duration::from_millis(20), &mut later).await.is_err());
        assert_eq!(tokio::time::timeout(Duration::from_millis(30), &mut later).await.unwrap().unwrap(), (Outcome::Gone, None));
    }));
}

#[test]
fn a_declared_loss_uses_one_window_from_evidence_arrival() {
    deterministic(|effects| Box::pin(async move {
        let shared = SharedLog::default();
        let (lifecycle, writer) = loss_lifecycle(&shared, &effects);
        let (db, _, evidence) = lost_database(&shared, &lifecycle, &writer, "lost", true).await;
        let turn = lifecycle.hold_turn(db).await;
        let mut loss = std::pin::pin!(lifecycle.declare_lost_surviving("lost", &evidence));
        assert!(tokio::time::timeout(Duration::from_millis(QUIET_MS + 20), &mut loss).await.is_err());
        drop(turn);

        let (outcome, surviving) = tokio::time::timeout(Duration::from_millis(20), &mut loss).await.unwrap().unwrap();
        assert!(matches!(outcome, Outcome::Created { .. }));
        assert!(surviving.is_some());
    }));
}
