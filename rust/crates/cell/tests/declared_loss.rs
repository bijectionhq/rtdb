use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rtdb_cell::decide::{LossEvidence, Place};
use rtdb_cell_membership::outcome::Outcome;
use rtdb_database::attached::TenantAccess;
use rtdb_domain::names::CellName;
use rtdb_domain::tenant::TenantMember;
use rtdb_cell_due::due::{Disposition, DueReporter, DueSet, ReportPosition};
use rtdb_cell::lifecycle::acts::{
    BirthPlan, Born, HeadAuthority, LifecycleActs, PreparedFork, RestoreFrontier, SealOp, SealOutcome,
    VerifiedDiscardBirth, WriterSeat,
};
use rtdb_cell::lifecycle::desk::HeadView;
use rtdb_cell::lifecycle::pool_heads::RetireOutcome;
use rtdb_cell_records::restore_points::RestorePoints;
use rtdb_cell::lifecycle::seats::{Reopening, Rolled};
use rtdb_cell::seat::SeatKind;
use rtdb_cell_records::name::DatabaseName;
use rtdb_cell_records::records::{
    ControlRecords, ForkDiscard, ForkDiscardTarget, LifecycleOutcome, LossHolds, LossStated, QuarantineEvidenceRecord,
    NamedRecord, RestoreReceipt, RouteClaim, TerminalSealEvidenceRecord,
};
use rtdb_cell::residency::Residency;
use rtdb_cell_records::standing::{Standing, TerminalDecision};
use bijection_effects::Monotonic;
use rtdb_value::census::CensusRegister;
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::coord::{TerminalCut, Version, WriterEpoch};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;
const NOT_FOUND: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb/not-found", rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::NotFound));

const QUIET_MS: u64 = 100;
/// The version of every hot head here.
const HOT_VERSION: u64 = 2;

fn stated() -> LossStated {
    LossStated { holds: LossHolds::NoneKnown, stated_by: "operator.c1.alice".into(), stated_at_millis: 1_000 }
}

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
    fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a rtdb_writer::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
    fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: rtdb_writer::due::HeadRead<'a, rtdb_writer::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
    fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [rtdb_writer::due::RowDeadlineDue], _: rtdb_writer::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
    fn clear_ended_row_deadlines<'a>(
        &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
        _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
        Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
    }
}

struct QuietHeads {
    monotonic: Arc<dyn Monotonic>,
    standings: parking_lot::Mutex<std::collections::BTreeMap<Db, (u64, u64, Standing)>>,
    /// The order each loss seal carried.
    orders: parking_lot::Mutex<std::collections::BTreeMap<Db, rtdb_cell::lifecycle::acts::LossOrder>>,
    /// Whether the evidence fails to show the hot segment lost.
    unproven: std::sync::atomic::AtomicBool,
    /// The births so far, and the lost database whose End the second birth waits for and then finds.
    births: std::sync::atomic::AtomicUsize,
    overtaken: parking_lot::Mutex<Option<Db>>,
}

impl QuietHeads {
    fn new(monotonic: Arc<dyn Monotonic>) -> Self {
        Self {
            monotonic, standings: Default::default(), orders: Default::default(), unproven: Default::default(),
            births: Default::default(), overtaken: Default::default(),
        }
    }

    fn insert_hot(&self, db: Db) {
        self.standings.lock().insert(db, (HOT_VERSION, 10, Standing::default()));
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
    async fn settle_standing_restore(&self, _: Db) -> Result<()> { Ok(()) }
    async fn give_up_lost_restore(&self, _: Db, _: &LossEvidence) -> Result<bool> { Ok(false) }
    async fn give_up_refused_restore(&self, _: Db, _: [u8; 32]) -> Result<bool> { Ok(false) }
    async fn restore_frontier(&self, db: Db, expected: logkeeper_contract::HeadVersion) -> Result<RestoreFrontier> {
        let (generation, lsn, _) = self.read_standing(db).await?;
        assert_eq!(generation, expected.0);
        Ok(RestoreFrontier { version: Version(lsn), last_commit: Version(lsn), writer_epoch: WriterEpoch(0) })
    }

    async fn locate(&self, db: Db) -> Result<Option<(u64, Place)>> {
        Ok(self.standings.lock().get(&db).map(|(v, _, s)| match s {
            Standing::Ended(_) => (*v, Place::Ended { moved: None }),
            Standing::Live { .. } => (*v, Place::Writer([1; 32])),
        }))
    }
    async fn selected_drop(&self, _: Db, _: u64) -> Result<rtdb_cell::lifecycle::acts::DropEvidence> { unreachable!() }
    async fn resume_cut(&self, _: Db, _: u64, _: rtdb_cell_records::standing::SuspensionCut, _: Option<&rtdb_cell_records::standing::KeptSeal>) -> Result<rtdb_cell::lifecycle::acts::ResumeCut> { unreachable!() }
    async fn selected_loss(&self, db: Db, _: u64) -> Result<rtdb_cell::lifecycle::acts::LossOrder> {
        Ok(self.orders.lock().get(&db).expect("the End selects its order").clone())
    }
    async fn admit_loss(&self, db: Db, version: u64, _: Db, _: &LossEvidence) -> Result<()> {
        assert_eq!(self.read_standing(db).await?.0, version);
        match self.unproven.load(std::sync::atomic::Ordering::SeqCst) {
            true => Err(Anomaly::from_code(rtdb_cell_records::errors::LOSS_EVIDENCE, "the evidence names another segment's keepers")),
            false => Ok(()),
        }
    }
    async fn apply_seal(&self, db: Db, op: SealOp) -> std::result::Result<SealOutcome, rtdb_cell::lifecycle::acts::Unsealed> {
        // Logkeeper waits out the lost writer's head lease before the End.
        if matches!(op, SealOp::DeclareLost { .. }) {
            self.monotonic.sleep(Duration::from_millis(QUIET_MS)).await;
        }
        let mut map = self.standings.lock();
        let entry = map.entry(db).or_insert((1, 0, Standing::default()));
        match op {
            SealOp::DeclareLost { expected_version, order, end_position } => {
                if entry.0 != expected_version {
                    return Err(Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, "the head moved").into());
                }
                entry.0 += 1;
                entry.2 = Standing::Ended(TerminalDecision::Lost { successor: order.successor.0, end_position });
                self.orders.lock().insert(db, *order);
            }
            _ => entry.0 += 1,
        }
        Ok(SealOutcome::Sealed { version: entry.0, lsn: entry.1, writer_epoch: 1 })
    }
    async fn birth(&self, db: Db, _: BirthPlan, _: rtdb_history::lineage::BirthTerms, _: rtdb_cell::lifecycle::acts::BirthAdmission) -> Result<Born> {
        let second = self.births.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1;
        let overtaken = *self.overtaken.lock();
        if let Some(lost) = overtaken.filter(|_| second) {
            while matches!(self.read_standing(lost).await?.2, Standing::Live { .. }) {
                self.monotonic.sleep(Duration::from_millis(1)).await;
            }
            return Err(Anomaly::gone("The lost database has ended"));
        }
        self.standings.lock().insert(db, (1, 10, Standing::default()));
        Ok(Born { version: 1, lsn: 10, writer_epoch: 1, birth_bytes: Vec::new(), loss_cut: None })
    }
    async fn prepare_fork(&self, _: Db, _: rtdb_cell_records::records::Rebuildable, _: PreparedFork, _: futures::future::BoxFuture<'_, Result<()>>) -> Result<Born> { unreachable!() }
    async fn require_unused_media(&self, _: Db) -> Result<()> { Ok(()) }
    async fn derive(&self, _: Db, _: Disposition) -> Result<DueSet> { Ok(DueSet::default()) }
    async fn append_history_window(&self, _: Db, _: Duration) -> Result<u64> { Ok(0) }
    async fn edit_census_register(&self, _: Db, _: CensusRegister) -> Result<()> { Ok(()) }
    async fn restore_points(&self, _: Db) -> Result<RestorePoints> { unreachable!() }
    async fn lost_erases(&self, _: Db) -> Result<rtdb_cell::lifecycle::desk::LostErases> { unreachable!() }
    async fn loss_holds(&self, _: Db) -> Result<Option<rtdb_cell::lifecycle::desk::LossHolds>> { unreachable!() }
    async fn decide_loss_holds(
        &self, _: rtdb_reclaim_ledger::collection::AdmittedLossDecision,
    ) -> Result<rtdb_cell::lifecycle::desk::LossHoldsAnswer> { unreachable!() }
    async fn head_view(&self, db: Db) -> Result<Option<HeadView>> {
        Ok(self.standings.lock().get(&db).cloned().map(|(v, p, s)| HeadView {
            version: v,
            position: rtdb_value::coord::Lsn(p),
            time_micros: None,
            writer_epoch: 1,
            standing: s,
        }))
    }
    async fn verify_fork_log_cut(&self, _: Db, _: rtdb_value::coord::TerminalCut, _: &[u8]) -> Result<()> { Ok(()) }

    async fn fork_birth(&self, _: Db) -> Result<Option<Vec<u8>>> { Ok(None) }
    async fn fork_time(&self, _minimum: rtdb_cell_records::timing::ValidatedClockBounds) -> Result<rtdb_cell_records::timing::ForkTimeWitness> {
        rtdb_cell_records::timing::ForkTimeWitness::from_validated(
            100,
            200,
            rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT,
            rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT,
        )
    }
    async fn resolve_restore_time(&self, _: Db, _: i64) -> Result<(u64, TerminalCut)> { unreachable!() }
    async fn verify_quarantine_bound(&self, _: Db, _: &QuarantineEvidenceRecord, _: &[u8]) -> Result<u64> { Ok(0) }
    async fn install_quarantine_successor(&self, _: Db, _: &QuarantineEvidenceRecord, _: &[u8], version: u64) -> Result<u64> {
        Ok(version)
    }
    async fn prepare_terminal_seal(&self, _: Db, expected_version: u64, _: &TerminalSealEvidenceRecord) -> Result<u64> { Ok(expected_version) }
    async fn recorded_restore(&self, _: Db, _: [u8; 32]) -> Result<Option<(Option<Db>, RestoreReceipt)>> { Ok(None) }
    async fn verify_discard_birth(&self, _: Db, _: &ForkDiscardTarget) -> Result<VerifiedDiscardBirth> {
        Err(Anomaly::from_code(NOT_FOUND, "missing"))
    }
    async fn retire_unborn(&self, _: Db, _: ForkDiscard, _: &[u8]) -> Result<RetireOutcome> { unreachable!() }
    async fn prepared_move_version(&self, _: Db, _: &Pool, _: &rtdb_cell_records::records::MoveAuthority) -> Result<u64> { Ok(0) }
    async fn head_for_attach(&self, db: Db) -> Result<Option<HeadView>> { self.head_view(db).await }
    async fn retire_moved_dues(&self, _: &rtdb_cell_records::records::MoveGuard<'_>) -> Result<()> { Ok(()) }
    async fn run_hygiene(&self, _: Db) -> Result<()> { Ok(()) }
    async fn roll(&self, _: Db, _: Reopening) -> Result<Rolled> { Ok(Rolled::Kept) }
    async fn release(&self, _: Db) {}
    async fn fence_for_move(&self, _: Db, _: rtdb_cell::lifecycle::acts::MoveFenceTarget) -> Result<Option<rtdb_cell::lifecycle::acts::Handed>> { Ok(None) }
    async fn base_under_lost_restore(&self, _: Db, _: Option<&rtdb_cell::decide::LossEvidence>, _: bool, _: Option<&str>) -> Result<Option<(u64, u64, Standing)>> { Ok(None) }
    async fn fork_id_spent(&self, _: Db) -> Result<bool> { Ok(false) }
    async fn is_fenced_unborn(&self, _: Db) -> Result<bool> { Ok(false) }
    async fn signed_source(&self, _: Db) -> Result<Option<Option<Db>>> { Ok(None) }
    async fn signed_predecessor(&self, _: Db) -> Result<Option<Db>> { Ok(None) }
    async fn database_end(&self, _: Db) -> Result<Option<rtdb_cell_records::records::DatabaseEnd>> { Ok(None) }
    async fn surviving_cut(&self, _: Db) -> Result<Option<rtdb_cell_records::records::SurvivingCut>> { Ok(None) }
    async fn forks_no_more(&self, _: Db, _: Db) -> Result<bool> { Ok(false) }
    async fn names_fork(&self, _: Db, _: Db) -> Result<bool> { Ok(false) }
    async fn basis_view(&self, db: Db) -> Result<Option<rtdb_cell::lifecycle::desk::HeadView>> { self.head_view(db).await }
    async fn is_unopened(&self, _: Db) -> Result<bool> { Ok(false) }
    async fn birth_evidence(&self, _: Db) -> Result<Option<Vec<u8>>> { Ok(None) }
    async fn terminal_cut_seal(&self, _: Db, _: &rtdb_cell_records::records::TerminalSealEvidenceRecord) -> Result<Option<rtdb_cell_records::standing::KeptSeal>> { Ok(None) }
    async fn retire_abandoned_unborn(&self, _: Db) -> Result<rtdb_cell::lifecycle::acts::AbandonedUnborn> { Ok(rtdb_cell::lifecycle::acts::AbandonedUnborn::Occupied) }
    async fn arm_unbound_birth(&self, _: Db) -> Result<Option<rtdb_cell_due::due_queue::ArmedTimer>> { Ok(None) }
    async fn birth_outlived(&self) -> rtdb_value::error::Anomaly { std::future::pending().await }
    async fn clear_unbound_birth(&self, _: &rtdb_cell_due::due_queue::ArmedTimer) -> Result<()> { Ok(()) }
    async fn birth_began(&self, _: Db) -> Result<bool> { Ok(true) }
    async fn arm_unborn_disposal(&self, _: Db) -> Result<()> { Ok(()) }
    async fn arm_lost_collection(&self, _: Db) -> Result<()> { Ok(()) }
    async fn loss_predecessor(&self, _: Db) -> Result<Option<Db>> { Ok(None) }
    async fn loss_successor_status(&self, _: Db, _: Db, _: Option<u64>) -> Result<rtdb_cell::lifecycle::acts::LossSuccessorStatus> {
        Ok(rtdb_cell::lifecycle::acts::LossSuccessorStatus::Superseded)
    }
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
        replaced: Vec::new(),
        terminated: vec!["i-0abc".into(), "i-0def".into()],
        statement: "both instances terminated in the console".into(),
        confirmed: true,
    }
}

fn harness(effects: &rtdb_effects::Effects) -> (Arc<QuietHeads>, Arc<LifecycleActs>, ControlRecords) {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let heads = Arc::new(QuietHeads::new(Arc::clone(effects.monotonic())));
    let acts = Arc::new(LifecycleActs::new(
        Cell::new("c"),
        Pool::new("p"),
        Arc::new(Residency::new(16, 8)),
        records.clone(),
        Arc::new(NoopReporter),
        Arc::clone(&heads) as Arc<dyn HeadAuthority>,
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    ));
    (heads, acts, records)
}

async fn publish_source(heads: &QuietHeads, acts: &LifecycleActs, records: &ControlRecords, db: Db, name: &DatabaseName) {
    let access = TenantAccess::for_local(CellName::try_from(acts.cell().to_string()).unwrap(), "alice", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16])).unwrap();
    let named = NamedRecord { birth_access: Some(access), ..NamedRecord::new(name.as_str(), rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap()) };
    records.create_named(acts.cell(), db, &named).await.unwrap();
    records.bind_name(acts.cell(), acts.pool(), name.as_str(), db, RouteClaim::Claim).await.unwrap();
    heads.insert_hot(db);
}

#[test]
fn a_declared_loss_waits_out_the_segment_head_lease() {
    deterministic(|effects| {
        Box::pin(async move {
            let (heads, acts, records) = harness(&effects);
            let db = Db(Uuid::from_u128(1));
            let successor = Db(Uuid::from_u128(2));
            let name = DatabaseName::parse("lost").unwrap();
            publish_source(&heads, &acts, &records, db, &name).await;
            let mut loss = std::pin::pin!(acts.declare_lost(
                db,
                &name,
                (name.clone(), successor),
                HOT_VERSION,
                Duration::from_secs(60),
                evidence(),
                stated(),
                None,
            ));
            assert!(tokio::time::timeout(Duration::from_millis(QUIET_MS - 1), &mut loss).await.is_err());
            assert_eq!(heads.read_standing(db).await.unwrap().0, 2);

            assert!(matches!(loss.await.unwrap(), LifecycleOutcome::Lost { successor: s, .. } if s == successor));
            assert!(matches!(heads.read_standing(db).await.unwrap().2, Standing::Ended(TerminalDecision::Lost { .. })));
            let source = records.binding(acts.cell(), db).await.unwrap().unwrap();
            let successor = records.binding(acts.cell(), successor).await.unwrap().unwrap();
            assert_eq!(successor.access, source.access);
            assert!(successor.access.admits(Some(TenantMember::Local { subject: "alice", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) })));
            assert!(!successor.access.admits(Some(TenantMember::Local { subject: "bob", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) })));
        })
    });
}

/// The evidence is judged before the successor's birth and the wait of the seal, so one that names the wrong keepers costs
/// nothing and leaves nothing to clean up.
#[test]
fn an_unproven_loss_is_refused_before_it_waits_or_births() {
    deterministic(|effects| {
        Box::pin(async move {
            let (heads, acts, records) = harness(&effects);
            let db = Db(Uuid::from_u128(5));
            let successor = Db(Uuid::from_u128(6));
            let name = DatabaseName::parse("unproven").unwrap();
            publish_source(&heads, &acts, &records, db, &name).await;
            heads.unproven.store(true, std::sync::atomic::Ordering::SeqCst);
            let refused = tokio::time::timeout(
                Duration::from_millis(QUIET_MS - 1),
                acts.declare_lost(db, &name, (name.clone(), successor), HOT_VERSION, Duration::from_secs(60), evidence(), stated(), None),
            )
            .await
            .expect("refused without the wait of the seal");
            assert_eq!(refused.unwrap_err().code, rtdb_cell_records::errors::LOSS_EVIDENCE);
            assert_eq!(heads.read_standing(db).await.unwrap().0, 2, "the head did not move");
            assert!(heads.read_standing(successor).await.is_err(), "no successor was born");
        })
    });
}

/// Two calls under one retry key carry the same successor and head version. One seal lands, and the call whose
/// seal finds the head moved answers the same loss and leaves the successor alone.
#[test]
fn two_calls_for_one_recorded_loss_answer_one_outcome() {
    deterministic(|effects| {
        Box::pin(async move {
            let (heads, acts, records) = harness(&effects);
            let (db, successor) = (Db(Uuid::from_u128(7)), Db(Uuid::from_u128(8)));
            let name = DatabaseName::parse("twice").unwrap();
            publish_source(&heads, &acts, &records, db, &name).await;
            let call = || acts.declare_lost(db, &name, (name.clone(), successor), HOT_VERSION, Duration::from_secs(60), evidence(), stated(), None);
            let (first, second) = tokio::join!(call(), call());
            let outcome = first.unwrap();
            assert_eq!(second.unwrap(), outcome);
            assert_eq!(heads.read_standing(db).await.unwrap().0, HOT_VERSION + 1, "one seal landed");
            assert!(matches!(heads.read_standing(successor).await.unwrap().2, Standing::Live { .. }));
            assert_eq!(call().await.unwrap(), outcome);
        })
    });
}

/// The slower call reaches the successor's birth after the faster one sealed the loss, and the birth finds the lost database
/// ended. It answers the same loss.
#[test]
fn a_call_whose_birth_finds_the_loss_sealed_answers_it() {
    deterministic(|effects| {
        Box::pin(async move {
            let (heads, acts, records) = harness(&effects);
            let (db, successor) = (Db(Uuid::from_u128(17)), Db(Uuid::from_u128(18)));
            let name = DatabaseName::parse("overtaken").unwrap();
            publish_source(&heads, &acts, &records, db, &name).await;
            *heads.overtaken.lock() = Some(db);
            let call = || acts.declare_lost(db, &name, (name.clone(), successor), HOT_VERSION, Duration::from_secs(60), evidence(), stated(), None);
            let (first, second) = tokio::join!(call(), call());
            let outcome = first.unwrap();
            assert_eq!(second.unwrap(), outcome);
            assert_eq!(heads.births.load(std::sync::atomic::Ordering::SeqCst), 2);
            assert_eq!(heads.read_standing(db).await.unwrap().0, HOT_VERSION + 1, "one seal landed");
            assert!(matches!(heads.read_standing(successor).await.unwrap().2, Standing::Live { .. }));
        })
    });
}

/// A plan names the head version it was made for. Once the head has moved on, the call refuses without a wait or a birth.
#[test]
fn a_loss_recorded_for_an_earlier_head_is_refused_before_it_waits_or_births() {
    deterministic(|effects| {
        Box::pin(async move {
            let (heads, acts, records) = harness(&effects);
            let (db, successor) = (Db(Uuid::from_u128(9)), Db(Uuid::from_u128(10)));
            let name = DatabaseName::parse("moved").unwrap();
            publish_source(&heads, &acts, &records, db, &name).await;
            let refused = tokio::time::timeout(
                Duration::from_millis(QUIET_MS - 1),
                acts.declare_lost(db, &name, (name.clone(), successor), HOT_VERSION - 1, Duration::from_secs(60), evidence(), stated(), None),
            )
            .await
            .expect("refused without the wait of the seal");
            assert_eq!(refused.unwrap_err().code, rtdb_cell_records::errors::LIFECYCLE_CONFLICT);
            assert!(heads.read_standing(successor).await.is_err(), "no successor was born");
        })
    });
}

#[test]
fn a_wake_takes_its_turn_after_the_seal_that_waits_out_the_lease() {
    deterministic(|effects| {
        Box::pin(async move {
            let (heads, acts, records) = harness(&effects);
            let db = Db(Uuid::from_u128(3));
            let successor = Db(Uuid::from_u128(4));
            let name = DatabaseName::parse("lost").unwrap();
            publish_source(&heads, &acts, &records, db, &name).await;
            let mut loss = std::pin::pin!(acts.declare_lost(
                db,
                &name,
                (name.clone(), successor),
                HOT_VERSION,
                Duration::from_secs(60),
                evidence(),
                stated(),
                None,
            ));
            let step = Duration::from_millis(20);
            assert!(tokio::time::timeout(step, &mut loss).await.is_err());
            let wake = || acts.wake(db, rtdb_cell::lifecycle::acts::WakeBasis::Ordinary, SeatKind::Serving);
            assert!(tokio::time::timeout(step, wake()).await.is_err(), "the seal holds the database's turn");
            assert!(matches!(loss.await.unwrap(), LifecycleOutcome::Lost { successor: s, .. } if s == successor));
            assert!(!matches!(wake().await, Ok(Outcome::Redirect { .. })), "no wake is sent to the lost writer");
        })
    });
}

#[test]
fn a_declared_loss_waits_concurrently_with_another_databases_loss() {
    deterministic(|effects| {
        Box::pin(async move {
            let (heads, acts, records) = harness(&effects);
            let d1 = Db(Uuid::from_u128(11));
            let s1 = Db(Uuid::from_u128(12));
            let d2 = Db(Uuid::from_u128(21));
            let s2 = Db(Uuid::from_u128(22));
            let n1 = DatabaseName::parse("earlier").unwrap();
            let n2 = DatabaseName::parse("later").unwrap();
            publish_source(&heads, &acts, &records, d1, &n1).await;
            publish_source(&heads, &acts, &records, d2, &n2).await;
            let mut earlier = std::pin::pin!(acts.declare_lost(d1, &n1, (n1.clone(), s1), HOT_VERSION, Duration::from_secs(60), evidence(), stated(), None));
            assert!(tokio::time::timeout(Duration::from_millis(40), &mut earlier).await.is_err());
            let mut later = std::pin::pin!(acts.declare_lost(d2, &n2, (n2.clone(), s2), HOT_VERSION, Duration::from_secs(60), evidence(), stated(), None));
            assert!(tokio::time::timeout(Duration::from_millis(40), &mut later).await.is_err());

            assert!(matches!(tokio::time::timeout(Duration::from_millis(30), &mut earlier).await.unwrap().unwrap(), LifecycleOutcome::Lost { .. }));
            assert!(tokio::time::timeout(Duration::from_millis(20), &mut later).await.is_err());
            assert!(matches!(tokio::time::timeout(Duration::from_millis(30), &mut later).await.unwrap().unwrap(), LifecycleOutcome::Lost { .. }));
        })
    });
}
