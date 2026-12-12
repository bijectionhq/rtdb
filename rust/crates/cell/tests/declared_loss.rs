use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rtdb_cell::decide::{LossEvidence, Outcome, Place};
use rtdb_cell::due::{Disposition, DueReporter, DueSet, ReportPosition};
use rtdb_cell::lifecycle::shard_topology::ShardSplit;
use rtdb_cell::lifecycle::acts::{
    BirthPlan, Born, HeadAuthority, LifecycleActs, PreparedFork, SealOp, SealOutcome,
    VerifiedDiscardBirth, WriterSeat,
};
use rtdb_cell::lifecycle::desk::HeadView;
use rtdb_cell::lifecycle::pool_heads::RetireOutcome;
use rtdb_cell::lifecycle::restore_points::RestorePoints;
use rtdb_cell::lifecycle::seats::{Reopening, Rolled, SeatKind};
use rtdb_cell::name::DatabaseName;
use rtdb_cell::records::{
    ControlRecords, ForkDiscard, ForkDiscardTarget, LifecycleOutcome, QuarantineEvidenceRecord,
    RestoreReceipt, TerminalSealEvidenceRecord,
};
use rtdb_cell::residency::Residency;
use rtdb_cell::standing::{Standing, TerminalDecision};
use rtdb_effects::Monotonic;
use rtdb_format::census::CensusRegister;
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::coord::{TerminalCut, Version, WriterEpoch};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;
const NOT_FOUND: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb/not-found", rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::NotFound));

const QUIET_MS: u64 = 100;

struct NoopReporter;
impl DueReporter for NoopReporter {
    fn report<'a>(
        &'a self,
        _: Uuid,
        _: ReportPosition,
        _: &'a DueSet,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }
}

struct QuietHeads {
    monotonic: Arc<dyn Monotonic>,
    standings: parking_lot::Mutex<std::collections::BTreeMap<Db, (u64, u64, Standing)>>,
}

impl QuietHeads {
    fn new(monotonic: Arc<dyn Monotonic>) -> Self {
        Self { monotonic, standings: Default::default() }
    }

    fn insert_hot(&self, db: Db) {
        self.standings.lock().insert(db, (2, 10, Standing::default()));
    }
}

#[async_trait]
impl HeadAuthority for QuietHeads {
    async fn read_standing(&self, db: Db) -> Result<(u64, u64, Standing)> {
        self.standings
            .lock()
            .get(&db)
            .cloned()
            .ok_or_else(|| Anomaly::from_code(NOT_FOUND, "missing"))
    }
    async fn restore_frontier(&self, db: Db, expected: logkeeper_contract::HeadVersion) -> Result<(Version, WriterEpoch)> {
        let (generation, lsn, _) = self.read_standing(db).await?;
        assert_eq!(generation, expected.0);
        Ok((Version(lsn), WriterEpoch(0)))
    }

    async fn locate(&self, db: Db) -> Result<Option<(u64, Place)>> {
        Ok(self.standings.lock().get(&db).map(|(v, _, s)| match s {
            Standing::Ended(_) => (*v, Place::Ended { moved: None }),
            Standing::Live { .. } => (*v, Place::Writer([1; 32])),
        }))
    }
    async fn apply_seal(&self, db: Db, op: SealOp) -> Result<SealOutcome> {
        let mut map = self.standings.lock();
        let entry = map.entry(db).or_insert((1, 0, Standing::default()));
        match op {
            SealOp::DeclareLost { successor, end_position, .. } => {
                entry.0 += 1;
                entry.2 = Standing::Ended(TerminalDecision::Lost { successor: successor.0, end_position });
            }
            _ => entry.0 += 1,
        }
        Ok(SealOutcome::Sealed { version: entry.0, lsn: entry.1, writer_epoch: 1 })
    }
    async fn birth(&self, db: Db, _: BirthPlan) -> Result<Born> {
        self.standings.lock().insert(db, (1, 10, Standing::default()));
        Ok(Born { version: 1, lsn: 10, writer_epoch: 1, birth_bytes: Vec::new(), loss_cut: None })
    }
    async fn prepare_fork(&self, _: Db, _: PreparedFork) -> Result<Born> { unreachable!() }
    async fn require_unclaimed(&self, _: Db) -> Result<()> { Ok(()) }
    async fn derive(&self, _: Db, _: Disposition) -> Result<DueSet> { Ok(DueSet::default()) }
    async fn append_history_window(&self, _: Db, _: Duration) -> Result<u64> { Ok(0) }
    async fn edit_census_register(&self, _: Db, _: CensusRegister) -> Result<()> { Ok(()) }
    async fn split_shards(&self, _: Db, _: &ShardSplit) -> Result<(u64, u64)> { Ok((7, 1)) }
    async fn merge_shard(&self, _: Db, _: u32) -> Result<u64> { Ok(12) }
    async fn declare_owner_lost(
        &self, _: Db, _: u32, _: Db, _: &LossEvidence,
    ) -> Result<(u64, rtdb_shard::RestoredShards)> {
        unreachable!("these scenarios declare database loss, never shard owner loss")
    }
    async fn restore_shards(&self, _: Db, _: Version, _: [u8; 32], _: Option<rtdb_history::edep::EdepCoverStamp>) -> Result<Option<(u64, rtdb_shard::RestoredShards)>> { Ok(None) }
    async fn restore_points(&self, _: Db) -> Result<RestorePoints> { unreachable!() }
    async fn head_view(&self, db: Db) -> Result<Option<HeadView>> {
        Ok(self.standings.lock().get(&db).cloned().map(|(v, p, s)| HeadView {
            version: v,
            position: p,
            writer_epoch: 1,
            standing: s,
        }))
    }
    async fn verify_fork_log_cut(&self, _: Db, _: rtdb_value::coord::TerminalCut, _: &[u8]) -> Result<()> { Ok(()) }

    async fn fork_birth(&self, _: Db) -> Result<Option<Vec<u8>>> { Ok(None) }
    async fn fork_time(&self) -> Result<(i64, i64)> { Ok((100, 200)) }
    async fn resolve_restore_time(&self, _: Db, _: i64) -> Result<(u64, TerminalCut)> { unreachable!() }
    async fn verify_quarantine_bound(&self, _: Db, _: &QuarantineEvidenceRecord, _: &[u8]) -> Result<u64> { Ok(0) }
    async fn install_quarantine_successor(&self, _: Db, _: &QuarantineEvidenceRecord, _: &[u8], _: u64) -> Result<()> { Ok(()) }
    async fn verify_terminal_children(&self, _: Db, _: &TerminalSealEvidenceRecord) -> Result<()> { Ok(()) }
    async fn recorded_restore(&self, _: Db, _: [u8; 32]) -> Result<Option<(Option<Db>, RestoreReceipt)>> { Ok(None) }
    async fn verify_discard_birth(&self, _: Db, _: &ForkDiscardTarget) -> Result<VerifiedDiscardBirth> {
        Err(Anomaly::from_code(NOT_FOUND, "missing"))
    }
    async fn retire_unborn(&self, _: Db, _: ForkDiscard, _: &[u8]) -> Result<RetireOutcome> { unreachable!() }
    async fn await_quiet(&self, _: Db) -> Result<()> {
        self.monotonic.sleep(Duration::from_millis(QUIET_MS)).await;
        Ok(())
    }
    async fn moved_standing(&self, _: Db, _: &Pool) -> Result<(u64, u64, Standing)> { Ok((0, 0, Standing::default())) }
    async fn retire_moved_dues(&self, _: Db, _: &Pool) -> Result<()> { Ok(()) }
    async fn run_hygiene(&self, _: Db) -> Result<()> { Ok(()) }
    async fn roll(&self, _: Db, _: Reopening) -> Result<Rolled> { Ok(Rolled::Kept) }
    async fn release(&self, _: Db) {}
    async fn fence_for_move(&self, _: Db) -> Result<bool> { Ok(true) }
}

fn deterministic<T>(f: impl FnOnce(rtdb_effects::Effects) -> std::pin::Pin<Box<dyn std::future::Future<Output = T>>>) -> T {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(0),
        rtdb_effects::deterministic::FaultPlan::empty(),
    )
    .unwrap();
    let effects = det.effects();
    det.block_on(f(effects))
}

fn evidence() -> LossEvidence {
    LossEvidence {
        keepers: vec![1, 2],
        terminated: vec!["i-0abc".into(), "i-0def".into()],
        statement: "both instances terminated in the console".into(),
        confirmed: true,
    }
}

fn harness(effects: &rtdb_effects::Effects) -> (Arc<QuietHeads>, Arc<LifecycleActs>) {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let heads = Arc::new(QuietHeads::new(Arc::clone(effects.monotonic())));
    let acts = Arc::new(LifecycleActs::new(
        Cell::new("c"),
        Pool::new("p"),
        Arc::new(Residency::new(16, 8)),
        records,
        Arc::new(NoopReporter),
        Arc::clone(&heads) as Arc<dyn HeadAuthority>,
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    ));
    (heads, acts)
}

#[test]
fn a_declared_loss_waits_out_the_segment_head_lease() {
    deterministic(|effects| {
        Box::pin(async move {
            let (heads, acts) = harness(&effects);
            let db = Db(Uuid::from_u128(1));
            let successor = Db(Uuid::from_u128(2));
            heads.insert_hot(db);
            let name = DatabaseName::parse("lost").unwrap();
            let mut loss = std::pin::pin!(acts.declare_lost(
                db,
                &name,
                (name.clone(), successor),
                Duration::from_secs(60),
                evidence(),
                None,
            ));
            assert!(tokio::time::timeout(Duration::from_millis(QUIET_MS - 1), &mut loss).await.is_err());
            assert_eq!(heads.read_standing(db).await.unwrap().0, 2);

            assert!(matches!(loss.await.unwrap(), LifecycleOutcome::Lost { successor: s, .. } if s == successor));
            assert!(matches!(heads.read_standing(db).await.unwrap().2, Standing::Ended(TerminalDecision::Lost { .. })));
        })
    });
}

#[test]
fn a_declared_loss_leaves_the_database_turn_available_to_wake_while_waiting_quiet() {
    deterministic(|effects| {
        Box::pin(async move {
            let (heads, acts) = harness(&effects);
            let db = Db(Uuid::from_u128(3));
            let successor = Db(Uuid::from_u128(4));
            heads.insert_hot(db);
            let name = DatabaseName::parse("lost").unwrap();
            let mut loss = std::pin::pin!(acts.declare_lost(
                db,
                &name,
                (name.clone(), successor),
                Duration::from_secs(60),
                evidence(),
                None,
            ));
            let step = Duration::from_millis(20);
            assert!(tokio::time::timeout(step, &mut loss).await.is_err());
            assert_eq!(
                tokio::time::timeout(step, acts.wake(db, false, SeatKind::Serving)).await.unwrap().unwrap(),
                Outcome::Redirect { writer: [1; 32] }
            );
            assert!(matches!(loss.await.unwrap(), LifecycleOutcome::Lost { successor: s, .. } if s == successor));
        })
    });
}

#[test]
fn a_declared_loss_waits_concurrently_with_another_databases_loss() {
    deterministic(|effects| {
        Box::pin(async move {
            let (heads, acts) = harness(&effects);
            let d1 = Db(Uuid::from_u128(11));
            let s1 = Db(Uuid::from_u128(12));
            let d2 = Db(Uuid::from_u128(21));
            let s2 = Db(Uuid::from_u128(22));
            heads.insert_hot(d1);
            heads.insert_hot(d2);
            let n1 = DatabaseName::parse("earlier").unwrap();
            let n2 = DatabaseName::parse("later").unwrap();
            let mut earlier = std::pin::pin!(acts.declare_lost(d1, &n1, (n1.clone(), s1), Duration::from_secs(60), evidence(), None));
            assert!(tokio::time::timeout(Duration::from_millis(40), &mut earlier).await.is_err());
            let mut later = std::pin::pin!(acts.declare_lost(d2, &n2, (n2.clone(), s2), Duration::from_secs(60), evidence(), None));
            assert!(tokio::time::timeout(Duration::from_millis(40), &mut later).await.is_err());

            assert!(matches!(tokio::time::timeout(Duration::from_millis(30), &mut earlier).await.unwrap().unwrap(), LifecycleOutcome::Lost { .. }));
            assert!(tokio::time::timeout(Duration::from_millis(20), &mut later).await.is_err());
            assert!(matches!(tokio::time::timeout(Duration::from_millis(30), &mut later).await.unwrap().unwrap(), LifecycleOutcome::Lost { .. }));
        })
    });
}
