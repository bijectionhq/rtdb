#![recursion_limit = "256"]

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rtdb_cell_due::due::{Disposition, DueReporter, DueSet, ReportPosition};
use rtdb_cell::lifecycle::acts::{
    BirthPlan, Born, DropEvidence, HeadAuthority, LifecycleActs, PreparedFork, RestoreFrontier, SealOp, SealOutcome,
    VerifiedDiscardBirth, WriterSeat,
};
use rtdb_cell::lifecycle::desk::{
    ActDispatcher, CallerScope, DropScope, HeadView, LifecycleAct, LifecycleDesk,
    LifecycleRead, LifecycleReadAnswer, LifecycleRequest,
};
use rtdb_cell::lifecycle::pool_heads::RetireOutcome;
use rtdb_cell_records::restore_points::RestorePoints;
use rtdb_history::lineage::DatabaseClass;
use rtdb_cell::lifecycle::seats::{Reopening, Rolled};
use rtdb_cell_records::name::DatabaseName;
use rtdb_cell_records::standing::ReceiptKey;
use rtdb_cell_records::records::{
    ControlFamily, ControlRecords, DropOrigin, DropRecord, ForkDiscard,
    ForkDiscardTarget, HistoryPolicy, LifecycleOutcome, QuarantineEvidenceRecord,
    RestoreReceipt, TerminalSealEvidenceRecord,
};
use rtdb_cell::residency::Residency;
use rtdb_cell_records::standing::{Standing, TerminalDecision};
use rtdb_format::census::CensusRegister;
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::coord::{TerminalCut, Version, WriterEpoch};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;
const NOT_FOUND: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb/not-found", rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::NotFound));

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

#[derive(Default)]
struct StubHeads {
    standings: parking_lot::Mutex<std::collections::BTreeMap<Db, (u64, u64, Standing)>>,
    drops: parking_lot::Mutex<std::collections::BTreeMap<(Db, u64), DropEvidence>>,
}

#[async_trait]
impl HeadAuthority for StubHeads {
    async fn read_standing(&self, db: Db) -> Result<(u64, u64, Standing)> {
        self.standings
            .lock()
            .get(&db)
            .cloned()
            .ok_or_else(|| Anomaly::from_code(NOT_FOUND, "missing"))
    }
    async fn settle_standing_restore(&self, _: Db) -> Result<()> { Ok(()) }
    async fn give_up_lost_restore(&self, _: Db, _: &rtdb_cell::decide::LossEvidence) -> Result<bool> { Ok(false) }
    async fn give_up_refused_restore(&self, _: Db, _: [u8; 32]) -> Result<bool> { Ok(false) }
    async fn restore_frontier(&self, db: Db, expected: logkeeper_contract::HeadVersion) -> Result<RestoreFrontier> {
        let (generation, lsn, _) = self.read_standing(db).await?;
        assert_eq!(generation, expected.0);
        Ok(RestoreFrontier { version: Version(lsn), last_commit: Version(lsn), writer_epoch: WriterEpoch(0) })
    }

    async fn locate(&self, _: Db) -> Result<Option<(u64, rtdb_cell::decide::Place)>> { Ok(None) }
    async fn selected_drop(&self, db: Db, version: u64) -> Result<DropEvidence> {
        self.drops.lock().get(&(db, version)).cloned().ok_or_else(|| Anomaly::from_code(NOT_FOUND, "missing Drop evidence"))
    }
    async fn resume_cut(&self, _: Db, _: u64, _: rtdb_cell_records::standing::SuspensionCut, _: Option<&rtdb_cell_records::standing::KeptSeal>) -> Result<rtdb_cell::lifecycle::acts::ResumeCut> { unreachable!() }
    async fn selected_loss(&self, _: Db, _: u64) -> Result<rtdb_cell::lifecycle::acts::LossOrder> { unreachable!() }
    async fn admit_loss(&self, _: Db, _: u64, _: Db, _: &rtdb_cell::decide::LossEvidence) -> Result<()> { unreachable!() }
    async fn apply_seal(&self, db: Db, op: SealOp) -> std::result::Result<SealOutcome, rtdb_cell::lifecycle::acts::Unsealed> {
        let mut map = self.standings.lock();
        let entry = map.entry(db).or_insert((1, 0, Standing::default()));
        match op {
            SealOp::Drop { expected_version, evidence, .. } => {
                assert_eq!(entry.0, expected_version);
                entry.0 += 1;
                entry.2 = Standing::Ended(TerminalDecision::Dropped { end_position: entry.1 });
                self.drops.lock().insert((db, entry.0), evidence);
            }
            SealOp::End { decision, .. } => {
                entry.0 += 1;
                entry.2 = Standing::Ended(decision);
            }
            SealOp::CommitStanding { next_standing, .. } => {
                entry.0 += 1;
                entry.2 = next_standing;
            }
            _ => {
                entry.0 += 1;
            }
        }
        Ok(SealOutcome::Sealed { version: entry.0, lsn: entry.1, writer_epoch: 1 })
    }
    async fn birth(&self, db: Db, _: BirthPlan, _: rtdb_history::lineage::BirthTerms, _: rtdb_cell::lifecycle::acts::BirthAdmission) -> Result<Born> {
        self.standings.lock().insert(db, (1, 0, Standing::default()));
        Ok(Born { version: 1, lsn: 0, writer_epoch: 1, birth_bytes: Vec::new(), loss_cut: None })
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
    async fn await_quiet(&self, _: Db) -> Result<()> { Ok(()) }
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

struct Direct(Arc<LifecycleActs>);
#[async_trait]
impl ActDispatcher for Direct {
    async fn dispatch(&self, _: &Pool, act: LifecycleAct, _budget: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<LifecycleOutcome> { self.0.act(act).await }
    async fn read(&self, _: &Pool, read: LifecycleRead, _budget: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<LifecycleReadAnswer> { self.0.read(read).await }
    async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
    async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
}

async fn setup(db: Db) -> (ControlRecords, LifecycleDesk) {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let cell = Cell::new("c");
    let pool = Pool::new("p");
    use rtdb_identity::{NodeIdentity, NodeSubject, PoolAddress, local::LocalAuthority, UrnSubjectCodec};
    let wall = rtdb_effects::system::wall();
    let authority = LocalAuthority::new(wall.clone(), Duration::from_secs(60), UrnSubjectCodec::logkeeper()).unwrap();
    let subject = NodeSubject::member(rtdb_domain::names::NodeId::new(Uuid::from_u128(1)).unwrap(), PoolAddress::control(cell.as_str()).unwrap());
    let control = NodeIdentity::obtain(&authority.caller(subject), authority.trust(), wall.now().to_system_time().unwrap()).await.unwrap();
    records.create_founder_authority(&cell, db, &pool, rtdb_tx::founder_authority::StaleWorkBound::Undeclared, &control).await.unwrap();
    let acts = Arc::new(LifecycleActs::new(
        cell.clone(),
        pool,
        Arc::new(Residency::new(8, 4)),
        records.clone(),
        Arc::new(NoopReporter),
        Arc::new(StubHeads::default()),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    ));
    let desk = LifecycleDesk::new(
        &rtdb_effects::system::effects(),
        cell,
        records.clone(),
        HistoryPolicy::default(),
        60_000,
        Arc::new(Direct(acts)),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    );
    (records, desk)
}

#[tokio::test]
async fn terminal_retention_cannot_exceed_the_policy_cap() {
    let db = Db(Uuid::from_u128(1));
    let (records, desk) = setup(db).await;
    let caller = CallerScope::Pool { principal: "op".into(), pool: Pool::new("p") };
    let name = DatabaseName::parse("orders").unwrap();
    let key1 = ReceiptKey { issued_at_millis: 10, principal: "op".into(), key: "k1".into() };
    desk.admit(
        &caller,
        &key1,
        10,
        LifecycleRequest::Create {
            statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
            founder: rtdb_cell::lifecycle::desk::FounderProvision::Declare { stale_work_bound_micros: None, id_chosen: false },
            audience: rtdb_domain::tenant::TenantSelectors::for_local("c".to_owned().try_into().unwrap(), "op", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None).unwrap(),
            custody_edep: None,
            name: name.clone(),
            pool: Pool::new("p"),
            history_window: None,
            planned: db,
            custody: rtdb_history::disposal::Custody::Standalone, class: DatabaseClass::Data,
            census: CensusRegister::ungrouped(), ceilings: Default::default(),
        },
    )
    .await
    .unwrap();

    let key2 = ReceiptKey { issued_at_millis: 11, principal: "op".into(), key: "k2".into() };
    let evidence = TerminalSealEvidenceRecord {
        database: db,
        successor: Uuid::from_u128(2),
        cut_version: rtdb_value::coord::Version(0),
        cut_time_micros: None,
        capture_digest: [5; 32],
        sealed_batch: None,
        split_children: Vec::new(),
        split_source: None,
        retain_for: 35 * 86_400 + 1,
        retain_until_micros: None,
    };
    let err = desk
        .admit(&caller, &key2, 11, LifecycleRequest::SealTerminal { pool: Pool::new("p"), db, evidence })
        .await
        .unwrap_err();
    assert_eq!(err.code.name, "rtdb.multi/terminal-retention");
    let prefix = ControlFamily::TerminalSealEvidence.prefix("c", &[&db.to_string()]).unwrap();
    assert!(records.terminal_evidence().scan_page(&prefix, None, 1).await.unwrap().0.is_empty());
}

#[tokio::test]
async fn a_plain_drop_refuses_a_terminal_seal_without_creating_evidence() {
    let db = Db(Uuid::from_u128(3));
    let (records, desk) = setup(db).await;
    let caller = CallerScope::Pool { principal: "op".into(), pool: Pool::new("p") };
    let name = DatabaseName::parse("orders").unwrap();
    let key1 = ReceiptKey { issued_at_millis: 10, principal: "op".into(), key: "k1".into() };
    desk.admit(
        &caller,
        &key1,
        10,
        LifecycleRequest::Create {
            statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
            founder: rtdb_cell::lifecycle::desk::FounderProvision::Declare { stale_work_bound_micros: None, id_chosen: false },
            audience: rtdb_domain::tenant::TenantSelectors::for_local("c".to_owned().try_into().unwrap(), "op", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None).unwrap(),
            custody_edep: None,
            name: name.clone(),
            pool: Pool::new("p"),
            history_window: None,
            planned: db,
            custody: rtdb_history::disposal::Custody::Standalone, class: DatabaseClass::Data,
            census: CensusRegister::ungrouped(), ceilings: Default::default(),
        },
    )
    .await
    .unwrap();
    let key2 = ReceiptKey { issued_at_millis: 11, principal: "op".into(), key: "k2".into() };
    desk.admit(
        &caller,
        &key2,
        11,
        LifecycleRequest::Drop {
            name: name.clone(),
            pool: Pool::new("p"),
            db,
            record: DropRecord { admitted_at_micros: None, unreadable_by_micros: 100, counters: Default::default(), origin: DropOrigin::default(), holds: rtdb_cell_records::records::DropHolds::Unbound },
            scope: DropScope::Ordinary,
            lost: None,
        },
    )
    .await
    .unwrap();
    let key3 = ReceiptKey { issued_at_millis: 12, principal: "op".into(), key: "k3".into() };
    let evidence = TerminalSealEvidenceRecord {
        database: db,
        successor: Uuid::from_u128(4),
        cut_version: rtdb_value::coord::Version(0),
        cut_time_micros: None,
        capture_digest: [5; 32],
        sealed_batch: None,
        split_children: Vec::new(),
        split_source: None,
        retain_for: 60,
        retain_until_micros: None,
    };
    let err = desk
        .admit(&caller, &key3, 12, LifecycleRequest::SealTerminal { pool: Pool::new("p"), db, evidence })
        .await
        .unwrap_err();
    assert_eq!(err.code.name, "rtdb.multi/standing-state");
    let prefix = ControlFamily::TerminalSealEvidence.prefix("c", &[&db.to_string()]).unwrap();
    assert!(records.terminal_evidence().scan_page(&prefix, None, 1).await.unwrap().0.is_empty());
}
