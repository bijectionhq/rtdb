#![recursion_limit = "256"]

//! Integration tests for the Pass C new lifecycle path (`LifecycleDesk`, `LifecycleActs`,
//! `HeadAuthority`, and node `DueExecutor`).

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_cell::decide::Place;
use rtdb_fold_persisted::obligations::{Disposition, DueReporter};
use rtdb_history::attachment::due::{DueSet, ReportPosition};
use rtdb_cell::lifecycle::acts::{
    AbandonedUnborn, BirthPlan, Born, HeadAuthority, LifecycleActs, LossSuccessorStatus, RestoreFrontier, SealOp,
    SealOutcome, WriterSeat,
};
use rtdb_cell::lifecycle::desk::{
    ActDispatcher, CallerScope, HeadView, LifecycleAct, LifecycleDesk, LifecycleRead,
    LifecycleReadAnswer, LifecycleReadRequest, LifecycleRequest, TerminalReplay,
};
use rtdb_cell::lifecycle::pool_heads::RetireOutcome;
use rtdb_cell_records::restore_points::{ReadableFloor, RestorableRange, RestoreMark, RestorePoints};
use rtdb_cell::lifecycle::seats::Rolled;
use rtdb_cell_registers::name::DatabaseName;
use rtdb_cell_registers::standing::ReceiptKey;
use rtdb_cell_registers::records::{
    ControlRecords, HistoryPolicy,
    LifecycleOutcome, NamedRecord, QuarantineEvidenceRecord, RestoreBasis, RestoreReceipt, RestoreStatement, RestoredCut, ScopeRef,
    ServingScope, TerminalSealEvidenceRecord,
};
use rtdb_cell::residency::Residency;
use rtdb_cell_registers::standing::{Standing, SuspensionId, TerminalDecision};
use rtdb_storage_encoding::coord::{Lsn, TerminalCut, Version, WriterEpoch};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::id::TableRef;
use uuid::Uuid;

#[derive(Default)]
struct FakeHeads {
    drop_evidence: Mutex<BTreeMap<Db, rtdb_cell::lifecycle::acts::DropEvidence>>,
    events: Mutex<Vec<String>>,
    heads: Mutex<std::collections::BTreeMap<Db, (u64, u64, u64, Standing)>>,
    hot_dbs: Mutex<BTreeSet<Db>>,
    moved_dbs: Mutex<BTreeSet<Db>>,
    /// Databases whose head a restore hides, with whether the keepers that must settle it answer.
    hidden_dbs: Mutex<BTreeMap<Db, bool>>,
    births: Mutex<std::collections::BTreeMap<Db, Vec<u8>>>,
    end_on_second_head_view: Mutex<Option<Db>>,
    restores: Mutex<std::collections::BTreeMap<(Db, [u8; 32]), RestoreReceipt>>,
    fail_next_exact_report: Mutex<bool>,
    occupied_children: Mutex<BTreeSet<Db>>,
    retired_unborn: Mutex<BTreeSet<Db>>,
    unborn_disposals: Mutex<Vec<Db>>,
    /// Unborn ids under which an attempt left something in storage.
    begun_births: Mutex<BTreeSet<Db>>,
    /// The source that the signed birth of a database names, and `None` in it for one that is no fork.
    signed_sources: Mutex<BTreeMap<Db, Option<Db>>>,
    signed_predecessors: Mutex<BTreeMap<Db, Db>>,
    loss_predecessors: Mutex<BTreeMap<Db, Db>>,
    loss_statuses: Mutex<BTreeMap<(Db, Db), LossSuccessorStatus>>,
    /// Restores that were refused for good.
    given_up_restores: Mutex<BTreeSet<(Db, [u8; 32])>>,
    fork_time_lo: Mutex<i64>,
    wakes: Mutex<Vec<Db>>,
    /// Holds the next seat at its write of the head: the first signal says that it is there, the second lets it go on.
    seat_gate: Mutex<Option<Arc<(tokio::sync::Notify, tokio::sync::Notify)>>>,
    /// Databases that open no fork edge any more.
    closed_parents: Mutex<BTreeSet<Db>>,
}

impl FakeHeads {
    fn insert_live(&self, db: Db, version: u64, lsn: u64, epoch: u64) {
        self.heads.lock().insert(db, (version, lsn, epoch, Standing::default()));
    }

    /// A database that nobody was told of yet.
    fn insert_born(&self, db: Db, version: u64, lsn: u64, epoch: u64) {
        self.heads.lock().insert(db, (version, lsn, epoch, Standing::at_birth()));
    }

    fn require_shown(&self, db: Db) -> Result<()> {
        if self.hidden_dbs.lock().contains_key(&db) {
            return Err(Anomaly::from_code(rtdb_log::errors::REFUSED_BUSY, "A restore hides the head"));
        }
        Ok(())
    }
}


impl DueReporter for FakeHeads {
    fn report<'a>(
        &'a self,
        _db: Uuid,
        position: ReportPosition,
        _set: &'a DueSet,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        self.events.lock().push(format!("report:v{}:cover={}", position.head_version, position.is_cover()));
        if !position.is_cover() && std::mem::take(&mut *self.fail_next_exact_report.lock()) {
            return Box::pin(async { Err(Anomaly::from_code(rtdb_cell_registers::errors::ACT_OUTCOME, "The exact report was interrupted")) });
        }
        Box::pin(async { Ok(()) })
    }
}

#[async_trait]
impl HeadAuthority for FakeHeads {
    async fn read_standing(&self, db: Db) -> Result<(u64, u64, Standing)> {
        self.require_shown(db)?;
        Ok(self.heads.lock().get(&db).map_or((0, 0, Standing::default()), |(v, l, _, s)| (*v, *l, s.clone())))
    }

    async fn settle_standing_restore(&self, db: Db) -> Result<()> {
        let mut hidden = self.hidden_dbs.lock();
        if hidden.get(&db) == Some(&false) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::ACT_OUTCOME, "The keepers of the restore do not answer"));
        }
        hidden.remove(&db);
        Ok(())
    }
    async fn give_up_lost_restore(&self, _: Db, _: &rtdb_cell::decide::LossEvidence) -> Result<bool> { Ok(false) }
    async fn give_up_refused_restore(&self, db: Db, retry_digest: [u8; 32]) -> Result<bool> {
        self.given_up_restores.lock().insert((db, retry_digest));
        Ok(true)
    }
    async fn restore_frontier(&self, db: Db, expected: logkeeper_contract::HeadVersion) -> Result<RestoreFrontier> {
        let heads = self.heads.lock();
        let (generation, lsn, writer_epoch, _) = heads.get(&db).unwrap();
        assert_eq!(*generation, expected.0);
        Ok(RestoreFrontier { version: Version(*lsn), last_commit: Version(*lsn), writer_epoch: WriterEpoch(*writer_epoch) })
    }

    async fn locate(&self, db: Db) -> Result<Option<(u64, Place)>> {
        self.require_shown(db)?;
        if self.moved_dbs.lock().contains(&db) {
            return Ok(Some((3, Place::Ended { moved: Some(Pool::new("p2")) })));
        }
        let hot = self.hot_dbs.lock().contains(&db);
        Ok(self.heads.lock().get(&db).map(|(v, _, _, s)| {
            let place = match s {
                Standing::Ended(_) => Place::Ended { moved: None },
                Standing::Live { .. } if hot => Place::Here,
                Standing::Live { .. } => Place::Parked { version: logkeeper_contract::HeadVersion(*v) },
            };
            (*v, place)
        }))
    }

    async fn selected_drop(&self, db: Db, _: u64) -> Result<rtdb_cell::lifecycle::acts::DropEvidence> {
        self.drop_evidence.lock().get(&db).cloned().ok_or_else(Anomaly::ended)
    }

    async fn resume_cut(&self, _: Db, _: u64, _: rtdb_cell_registers::standing::SuspensionCut, _: Option<rtdb_log::EvidenceDigest>) -> Result<rtdb_cell::lifecycle::acts::ResumeCut> { unreachable!() }
    async fn kept_seal(&self, _: Db, _: Option<rtdb_log::EvidenceDigest>) -> Result<Option<rtdb_cell_registers::standing::KeptSeal>> { Ok(None) }
    async fn selected_loss(&self, _: Db, _: u64) -> Result<rtdb_cell::lifecycle::acts::LossOrder> { unreachable!() }
    async fn admit_loss(&self, _: Db, _: u64, _: Db, _: &rtdb_cell::decide::LossEvidence) -> Result<()> { unreachable!() }
    async fn apply_seal(&self, db: Db, op: SealOp) -> std::result::Result<SealOutcome, rtdb_cell::lifecycle::acts::Unsealed> {
        let gate = if matches!(op, SealOp::Seat { .. }) { self.seat_gate.lock().take() } else { None };
        if let Some(gate) = gate {
            gate.0.notify_one();
            gate.1.notified().await;
        }
        let mut heads = self.heads.lock();
        let entry = heads.entry(db).or_insert((0, 0, 1, Standing::default()));
        match op {
            SealOp::Park { .. } => { entry.0 += 1; }
            SealOp::CommitStanding { next_standing, .. } | SealOp::BeginResume { next_standing, .. }
            | SealOp::FinishResume { next_standing, .. } | SealOp::WithdrawResume { next_standing, .. } => {
                entry.0 += 1;
                entry.3 = next_standing;
            }
            SealOp::Suspend { expected_version, identity } => {
                assert_eq!(entry.0, expected_version);
                assert_eq!(entry.2, identity.writer_epoch);
                entry.0 += 1;
                let cut = rtdb_cell_registers::standing::SuspensionCut {
                    head_position: entry.1, cut_version: rtdb_storage_encoding::coord::Version(entry.1), head_version: entry.0, time_micros: None, frame_digest: None,
                };
                entry.3 = entry.3.step(rtdb_cell_registers::standing::StandingEvent::BeginSuspend { identity: identity.clone(), cut })
                    .and_then(|standing| standing.step(rtdb_cell_registers::standing::StandingEvent::CompleteSuspend { identity, cut, fence_sealed: None }))
                    .map_err(rtdb_cell_registers::standing::StandingRefusal::into_anomaly)?;
            }
            SealOp::Seat { next_standing, writer_epoch, .. } => {
                entry.0 += 1;
                entry.2 = writer_epoch;
                entry.3 = next_standing;
                self.hot_dbs.lock().insert(db);
                self.wakes.lock().push(db);
            }
            SealOp::Drop { evidence, .. } | SealOp::DropUnderRestore { evidence, .. } => {
                self.drop_evidence.lock().insert(db, evidence);
                entry.0 += 1;
                entry.3 = Standing::Ended(TerminalDecision::Dropped { end_position: entry.1 });
            }
            SealOp::End { decision, .. } => {
                entry.0 += 1;
                entry.3 = Standing::Ended(decision);
            }
            SealOp::Restore { target_position, retry_digest, .. } => {
                let pred_epoch = entry.2;
                let source_through = entry.1;
                entry.0 += 1;
                entry.1 = source_through + 1;
                entry.2 += 1;
                if let Some(next) = entry.3.after_restore(pred_epoch)? { entry.3 = next; }
                let receipt = RestoreReceipt {
                    predecessor: ServingScope {
                        r#ref: ScopeRef { database_id: db, writer_epoch: pred_epoch },
                        pool: Pool::new("p1"),
                        cell: Cell::new("c1"),
                    },
                    successor: ServingScope {
                        r#ref: ScopeRef { database_id: db, writer_epoch: entry.2 },
                        pool: Pool::new("p1"),
                        cell: Cell::new("c1"),
                    },
                    restored: Some(RestoredCut {
                        mark: RestoreMark { cap: target_position, at: rtdb_storage_encoding::coord::Version(source_through + 41), cap_time_micros: Some(500) },
                        source_through: rtdb_storage_encoding::coord::Lsn(source_through),
                        source_root: [7; 32],
                        proof: rtdb_history::lineage::restore::RestoreCutProof::Genesis,
                        marker: rtdb_history::lineage::restore::RestoredCutSeal {
                            frame_digest: [1; 32],
                            sealed: vec![2],
                        },
                        sealed_restore: Vec::new(),
                    }),
                    marker_home_lsn: None,
                };
                self.restores.lock().insert((db, retry_digest), receipt);
            }
            SealOp::RecordQuarantine { mark } => {
                entry.0 += 1;
                entry.3 = entry.3.step(rtdb_cell_registers::standing::StandingEvent::RecordQuarantine(mark))
                    .map_err(rtdb_cell_registers::standing::StandingRefusal::into_anomaly)?;
            }
            SealOp::PrepareMove { .. } => {
                let (version, lsn, writer_epoch, _) = entry;
                return Ok(SealOutcome::Sealed { version: *version, lsn: *lsn, writer_epoch: *writer_epoch });
            }
            SealOp::Adopt { .. } | SealOp::RefuseMove { .. } => {
                entry.0 += 1;
            }
            SealOp::DeclareLost { order, end_position, .. } => {
                entry.0 += 1;
                entry.3 = Standing::Ended(TerminalDecision::Lost { successor: order.successor.0, end_position });
            }
        }
        Ok(SealOutcome::Sealed { version: entry.0, lsn: entry.1, writer_epoch: entry.2 })
    }

    async fn birth(&self, db: Db, _plan: BirthPlan, _: rtdb_history::lineage::BirthTerms, _: rtdb_cell::lifecycle::acts::BirthAdmission) -> Result<Born> {
        self.heads.lock().entry(db).or_insert((1, 0, 1, Standing::default()));
        let bytes = db.0.as_bytes().to_vec();
        self.births.lock().insert(db, bytes.clone());
        self.events.lock().push(format!("birth:{db}"));
        Ok(Born { version: 1, lsn: 0, writer_epoch: 1, birth_bytes: bytes, loss_cut: None })
    }

    async fn is_fenced_unborn(&self, db: Db) -> Result<bool> { Ok(self.retired_unborn.lock().contains(&db)) }

    async fn fork_id_spent(&self, child: Db) -> Result<bool> {
        Ok(self.retired_unborn.lock().contains(&child)
            || matches!(self.heads.lock().get(&child), Some((_, _, _, Standing::Ended(TerminalDecision::Dropped { .. })))))
    }

    async fn database_end(&self, db: Db) -> Result<Option<rtdb_cell_registers::records::DatabaseEnd>> {
        Ok(match self.heads.lock().get(&db) {
            Some((_, _, _, Standing::Ended(decision))) => Some(rtdb_cell_registers::records::DatabaseEnd::decided(decision, None)),
            _ => None,
        })
    }

    async fn forks_no_more(&self, parent: Db, child: Db) -> Result<bool> {
        Ok(self.closed_parents.lock().contains(&parent) && !self.births.lock().contains_key(&child))
    }

    async fn names_fork(&self, _: Db, child: Db) -> Result<bool> {
        Ok(self.births.lock().contains_key(&child) || self.occupied_children.lock().contains(&child) || self.retired_unborn.lock().contains(&child))
    }

    async fn require_unused_media(&self, db: Db) -> Result<()> {
        if self.heads.lock().contains_key(&db) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::CLAIMED_ID_TAKEN, "used"));
        }
        Ok(())
    }

    async fn derive(&self, _db: Db, _disposition: Disposition) -> Result<DueSet> {
        Ok(DueSet::empty())
    }

    async fn append_history_window(&self, _db: Db, _window: Duration) -> Result<u64> { Ok(1) }
    async fn lost_erases(&self, _db: Db) -> Result<rtdb_cell::lifecycle::desk::LostErases> { Ok(Default::default()) }
    async fn restore_points(&self, _db: Db) -> Result<RestorePoints> {
        Ok(RestorePoints {
            last_commit: Version(1),
            readable_floor: ReadableFloor { system_time_micros: 0, history_window_secs: 60 },
            restorable: RestorableRange { from_micros: 0, through_micros: 1 },
        })
    }

    async fn head_view(&self, db: Db) -> Result<Option<HeadView>> {
        let mut heads = self.heads.lock();
        let view = heads.get(&db).map(|(version, position, writer_epoch, standing)| HeadView {
            version: *version,
            position: Lsn(*position),
            time_micros: None,
            writer_epoch: *writer_epoch,
            standing: standing.clone(),
        });
        if self.end_on_second_head_view.lock().as_ref() == Some(&db) {
            *self.end_on_second_head_view.lock() = None;
            if let Some(entry) = heads.get_mut(&db) {
                entry.3 = Standing::Ended(TerminalDecision::Dropped { end_position: entry.1 });
            }
        }
        Ok(view)
    }

    async fn verify_fork_log_cut(&self, _: Db, _: rtdb_storage_encoding::coord::TerminalCut, _: &[u8]) -> Result<()> { Ok(()) }

    async fn fork_birth(&self, child: Db) -> Result<Option<Vec<u8>>> {
        Ok(self.births.lock().get(&child).cloned())
    }

    async fn fork_time(&self, _minimum: rtdb_cell_registers::timing::ValidatedClockBounds) -> Result<rtdb_cell_registers::timing::ForkTimeWitness> {
        let lo = *self.fork_time_lo.lock();
        let lo = if lo == 0 { 100 } else { lo };
        rtdb_cell_registers::timing::ForkTimeWitness::from_validated(
            lo,
            lo + 100,
            rtdb_cell_registers::timing::ValidatedClockBounds::DEFAULT,
            rtdb_cell_registers::timing::ValidatedClockBounds::DEFAULT,
        )
    }
    async fn resolve_restore_time(&self, _db: Db, as_of_micros: i64) -> Result<(u64, TerminalCut)> {
        Ok((1, TerminalCut { position: 1, time_micros: Some(as_of_micros) }))
    }
    async fn verify_quarantine_bound(&self, _db: Db, _evidence: &QuarantineEvidenceRecord, _seal: &[u8]) -> Result<u64> {
        Ok(0)
    }
    async fn install_quarantine_successor(&self, _: Db, _: &QuarantineEvidenceRecord, _: &[u8], version: u64) -> Result<u64> {
        Ok(version)
    }
    async fn prepare_terminal_seal(&self, _db: Db, expected_version: u64, _evidence: &TerminalSealEvidenceRecord) -> Result<u64> {
        Ok(expected_version)
    }

    async fn recorded_restore(&self, db: Db, retry_digest: [u8; 32]) -> Result<Option<RestoreReceipt>> {
        if self.given_up_restores.lock().contains(&(db, retry_digest)) {
            // A node's answer reaches Control with the code of its kind.
            return Err(Anomaly::from_code(rtdb_writer::errors::RESTORE_GIVEN_UP.public_code(), "The restore was given up"));
        }
        Ok(self.restores.lock().get(&(db, retry_digest)).cloned())
    }

    async fn retire_abandoned_unborn(&self, db: Db) -> Result<AbandonedUnborn> {
        if self.heads.lock().contains_key(&db) || self.occupied_children.lock().contains(&db) {
            return Ok(AbandonedUnborn::Occupied);
        }
        self.retired_unborn.lock().insert(db);
        Ok(AbandonedUnborn::Retired)
    }
    async fn birth_began(&self, db: Db) -> Result<bool> { Ok(self.begun_births.lock().contains(&db)) }
    async fn signed_source(&self, child: Db) -> Result<Option<Option<Db>>> { Ok(self.signed_sources.lock().get(&child).copied()) }
    async fn signed_predecessor(&self, successor: Db) -> Result<Option<Db>> { Ok(self.signed_predecessors.lock().get(&successor).copied()) }
    async fn arm_unborn_disposal(&self, db: Db) -> Result<()> {
        self.unborn_disposals.lock().push(db);
        Ok(())
    }
    async fn arm_lost_collection(&self, _: Db) -> Result<()> { Ok(()) }
    async fn loss_predecessor(&self, db: Db) -> Result<Option<Db>> {
        Ok(self.loss_predecessors.lock().get(&db).copied())
    }
    async fn loss_successor_status(&self, lost: Db, successor: Db, _: Option<u64>) -> Result<LossSuccessorStatus> {
        Ok(self
            .loss_statuses
            .lock()
            .get(&(lost, successor))
            .copied()
            .unwrap_or(LossSuccessorStatus::Superseded))
    }
    async fn prepared_move_version(&self, _: Db, _: &Pool, _: &rtdb_cell_registers::records::MoveAuthority) -> Result<u64> { Ok(0) }
    async fn retire_moved_dues(&self, _: &rtdb_cell_registers::records::MoveGuard<'_>) -> Result<()> { Ok(()) }
    async fn run_hygiene(&self, _db: Db) -> Result<()> { Ok(()) }
    async fn roll(&self, _db: Db, _reopening: rtdb_cell::lifecycle::seats::Reopening) -> Result<Rolled> { Ok(Rolled::Kept) }
    async fn release(&self, _db: Db) {}
    async fn fence_for_move(&self, _db: Db, _: rtdb_cell::lifecycle::acts::MoveFenceTarget) -> Result<Option<rtdb_cell::lifecycle::acts::Handed>> { Ok(None) }
    async fn base_under_lost_restore(&self, _: Db, _: Option<&rtdb_cell::decide::LossEvidence>, _: bool, _: Option<&str>) -> Result<Option<(u64, u64, Standing)>> { Ok(None) }
    async fn surviving_cut(&self, _: Db) -> Result<Option<rtdb_cell_registers::records::SurvivingCut>> { Ok(None) }
    async fn basis_view(&self, db: Db) -> Result<Option<rtdb_cell::lifecycle::desk::HeadView>> { self.head_view(db).await }
    async fn is_unopened(&self, _: Db) -> Result<bool> { Ok(false) }
    async fn birth_evidence(&self, _: Db) -> Result<Option<Vec<u8>>> { Ok(None) }
    async fn terminal_cut_seal(&self, _: Db, _: &rtdb_cell_registers::records::TerminalSealEvidenceRecord) -> Result<Option<rtdb_cell_registers::standing::KeptSeal>> { Ok(None) }
    async fn arm_unbound_birth(&self, _: Db) -> Result<Option<rtdb_cell::maintenance::due_queue::ArmedTimer>> { Ok(None) }
    async fn birth_outlived(&self) -> rtdb_value::error::Anomaly { std::future::pending().await }
    async fn clear_unbound_birth(&self, _: &rtdb_cell::maintenance::due_queue::ArmedTimer) -> Result<()> { Ok(()) }
}

struct DirectDispatcher {
    acts: Arc<LifecycleActs>,
    dispatches: Mutex<Vec<String>>,
}

#[async_trait]
impl ActDispatcher for DirectDispatcher {
    async fn dispatch(&self, _pool: &Pool, act: LifecycleAct, _budget: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<LifecycleOutcome> {
        self.dispatches.lock().push(format!("{act:?}"));
        self.acts.act(act).await
    }

    async fn read(&self, _pool: &Pool, read: LifecycleRead, _budget: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<LifecycleReadAnswer> {
        self.acts.read(read).await
    }
    async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
    async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
}

fn harness() -> (ControlRecords, Arc<FakeHeads>, Arc<LifecycleActs>, Arc<DirectDispatcher>, LifecycleDesk) {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let heads = Arc::new(FakeHeads::default());
    let residency = Arc::new(Residency::new(64, 16));
    let acts = Arc::new(LifecycleActs::new(rtdb_effects::system::monotonic(),
        Cell::new("c1"),
        Pool::new("p1"),
        residency,
        records.clone(),
        heads.clone(),
        heads.clone(),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    ));
    let dispatcher = Arc::new(DirectDispatcher { acts: acts.clone(), dispatches: Mutex::new(Vec::new()) });
    let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
    let desk = LifecycleDesk::new(
        &rtdb_effects::system::effects(),
        Cell::new("c1"),
        records.clone(),
        policy,
        30_000,
        dispatcher.clone(),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    );
    (records, heads, acts, dispatcher, desk)
}

#[tokio::test]
async fn a_named_fork_keeps_its_parents_tenant_access() {
    use rtdb_history::attachment::tenant_access::TenantAccess;
    use rtdb_domain::names::CellName;
    use rtdb_domain::tenant::TenantMember;

    let (records, heads, acts, _, _) = harness();
    let cell = Cell::new("c1");
    let realm = CellName::try_from("c1".to_owned()).unwrap();
    let parent = Db(Uuid::from_u128(100));
    let child = Db(Uuid::from_u128(101));
    let named = NamedRecord {
        birth_access: Some(TenantAccess::for_local(realm, "alice", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16])).unwrap()),
        ..NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    };
    records.create_named(&cell, parent, &named).await.unwrap();
    heads.insert_live(parent, 3, 12, 1);

    let name = DatabaseName::parse("orders-fork").unwrap();
    acts.fork(parent, child, &name, 12, None, None).await.unwrap();
    let source = records.binding(&cell, parent).await.unwrap().unwrap();
    let fork = records.binding(&cell, child).await.unwrap().unwrap();
    assert_eq!(fork.access, source.access);
    assert!(fork.access.admits(Some(TenantMember::Local { subject: "alice", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) })));
    assert!(!fork.access.admits(Some(TenantMember::Local { subject: "bob", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) })));
}

#[tokio::test]
async fn restore_returns_cut_proof_receipt_handles_at_head_and_ends_only_the_suspension_it_names() {
    let (records, heads, _, _, desk) = harness();
    let db = Db(Uuid::from_u128(400));
    records.create_named(&Cell::new("c1"), db, &NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    heads.insert_live(db, 4, 15, 3);
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };

    // Restoring to the current head position returns an unchanged receipt with restored: None.
    let at_head_key = ReceiptKey { issued_at_millis: 4_000, principal: "alice".into(), key: "rest-head".into() };
    let at_head = desk
        .admit(
            &caller,
            &at_head_key,
            4_000,
            LifecycleRequest::Restore {
                custody_edep: None,
                name: Some(DatabaseName::parse("orders").unwrap()),
                pool: Pool::new("p1"),
                db,
                target: TerminalCut { position: 15, time_micros: None },
                statement: RestoreStatement { restored: db, basis: RestoreBasis::Standalone { last_commit: 15 } },
                sender: rtdb_cell_registers::standing::SuspensionParty::operator("operator"),

            },
        )
        .await
        .unwrap();
    let LifecycleOutcome::Restored { receipt: Some(receipt), marker_position, writer_epoch, .. } = at_head else {
        panic!("expected Restored with receipt");
    };
    assert_eq!((marker_position, writer_epoch), (15, 3));
    assert!(receipt.restored.is_none());
    assert_eq!(receipt.predecessor, receipt.successor);

    // Rewinding below the head records and returns the full RestoreReceipt with proof and marker.
    let rewind_key = ReceiptKey { issued_at_millis: 4_010, principal: "alice".into(), key: "rest-rewind".into() };
    let rewound = desk
        .admit(
            &caller,
            &rewind_key,
            4_010,
            LifecycleRequest::Restore {
                custody_edep: None,
                name: Some(DatabaseName::parse("orders").unwrap()),
                pool: Pool::new("p1"),
                db,
                target: TerminalCut { position: 8, time_micros: None },
                statement: RestoreStatement { restored: db, basis: RestoreBasis::Standalone { last_commit: 15 } },
                sender: rtdb_cell_registers::standing::SuspensionParty::operator("operator"),

            },
        )
        .await
        .unwrap();
    let LifecycleOutcome::Restored { receipt: Some(receipt), marker_position, writer_epoch, .. } = rewound else {
        panic!("expected Restored with cut receipt");
    };
    assert_eq!((marker_position, writer_epoch), (16, 4));
    assert_eq!(receipt.predecessor.r#ref.writer_epoch, 3);
    assert_eq!(receipt.successor.r#ref.writer_epoch, 4);
    let cut = receipt.restored.expect("cut proof present");
    assert_eq!(cut.mark.cap, rtdb_storage_encoding::coord::Version(8));
    assert_eq!(cut.source_through, rtdb_storage_encoding::coord::Lsn(15));
    assert_eq!(cut.mark.at, rtdb_storage_encoding::coord::Version(56));
    assert_eq!(cut.source_root, [7; 32]);

    // A suspended database takes only the restore that names its suspension.
    let suspended_db = Db(Uuid::from_u128(401));
    let id = rtdb_cell_registers::standing::SuspensionId { database_id: suspended_db.0, writer_epoch: 1, retry_key: b"s".to_vec(), began_by: rtdb_cell_registers::standing::SuspensionParty::caller("owner") };
    let cut = rtdb_cell_registers::standing::SuspensionCut { head_position: 5, cut_version: rtdb_storage_encoding::coord::Version(5), head_version: 2, time_micros: None, frame_digest: None };
    let standing = Standing::default()
        .step(rtdb_cell_registers::standing::StandingEvent::BeginSuspend { identity: id.clone(), cut })
        .and_then(|s| s.step(rtdb_cell_registers::standing::StandingEvent::CompleteSuspend { identity: id, cut, fence_sealed: None }))
        .unwrap();
    heads.heads.lock().insert(suspended_db, (2, 5, 1, standing));
    records.create_named(&Cell::new("c1"), suspended_db, &NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    let susp_key = ReceiptKey { issued_at_millis: 4_020, principal: "alice".into(), key: "rest-susp".into() };
    let order = |basis| LifecycleRequest::Restore {
        custody_edep: None,
        name: Some(DatabaseName::parse("orders").unwrap()),
        pool: Pool::new("p1"),
        db: suspended_db,
        target: TerminalCut { position: 2, time_micros: None },
        statement: RestoreStatement { restored: suspended_db, basis },
        sender: rtdb_cell_registers::standing::SuspensionParty::operator("operator"),

    };
    let err = desk.admit(&caller, &susp_key, 4_020, order(RestoreBasis::Standalone { last_commit: 15 })).await.unwrap_err();
    assert_eq!(err.code.name, rtdb_value::error::SUSPENDED);
    assert!(heads.heads.lock()[&suspended_db].3.is_suspended());

    let named = order(RestoreBasis::Suspension {
        writer_epoch: 1, retry_key: b"s".to_vec(), fence: TerminalCut { position: 5, time_micros: None },
    });
    let named_key = ReceiptKey { issued_at_millis: 4_030, principal: "alice".into(), key: "rest-named".into() };
    let unavailable = rtdb_cell_registers::errors::ACT_OUTCOME;
    assert_eq!(desk.replay_restore(&caller, &named_key, &named).await.unwrap_err().code, unavailable, "no route says which pool took the order");
    records.claim_route(&Cell::new("c1"), "orders", &Pool::new("p1"), suspended_db, true).await.unwrap();
    assert_eq!(desk.replay_restore(&caller, &named_key, &named).await.unwrap(), None, "a replay starts no restore");
    assert!(heads.heads.lock()[&suspended_db].3.is_suspended());
    let done = desk.admit(&caller, &named_key, 4_030, named.clone()).await.unwrap();
    assert!(!heads.heads.lock()[&suspended_db].3.is_suspended());
    assert_eq!(desk.replay_restore(&caller, &named_key, &named).await.unwrap(), Some(done));
    let again = ReceiptKey { key: "rest-again".into(), ..named_key };
    let late = desk.admit(&caller, &again, 4_040, named).await.unwrap_err();
    assert_eq!(late.code, rtdb_writer::errors::WRITER_EPOCH_STALE, "another order for the same cut is not answered from the first");
}

/// The first answer of a refused restore can be lost. A repeat then hears for certain that nothing was undone, as long as its
/// key lives and not only after it, and the suspension stands for another order.
#[tokio::test]
async fn a_restore_that_is_refused_for_good_is_without_effect_on_every_repeat() {
    let (records, heads, _, _, desk) = harness();
    let db = Db(Uuid::from_u128(403));
    records.create_named(&Cell::new("c1"), db, &NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    let id = SuspensionId { database_id: db.0, writer_epoch: 1, retry_key: b"s".to_vec(), began_by: rtdb_cell_registers::standing::SuspensionParty::caller("owner") };
    let cut = rtdb_cell_registers::standing::SuspensionCut { head_position: 5, cut_version: rtdb_storage_encoding::coord::Version(5), head_version: 2, time_micros: None, frame_digest: None };
    heads.heads.lock().insert(db, (2, 5, 1, Standing::default().suspend_at(id, cut, None).unwrap()));
    let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
    let order = |position, named: &[u8]| LifecycleRequest::Restore {
        custody_edep: None,
        name: Some(DatabaseName::parse("orders").unwrap()),
        pool: Pool::new("p1"),
        db,
        target: TerminalCut { position, time_micros: None },
        statement: RestoreStatement { restored: db, basis: RestoreBasis::Suspension {
            writer_epoch: 1, retry_key: named.to_vec(), fence: TerminalCut { position: 5, time_micros: None },
        } },
        sender: rtdb_cell_registers::standing::SuspensionParty::caller("owner"),

    };
    let key = |key: &str| ReceiptKey { issued_at_millis: 4_000, principal: "alice".into(), key: key.into() };

    let first = desk.admit(&caller, &key("past"), 4_000, order(9, b"s")).await.unwrap_err();
    assert_eq!((first.code.clone(), first.is_without_effect()), (rtdb_cell_registers::errors::RESTORE_TARGET, true));
    for now in [4_001, 5_000] {
        let again = desk.admit(&caller, &key("past"), now, order(9, b"s")).await.unwrap_err();
        let given_up = rtdb_writer::errors::RESTORE_GIVEN_UP.kind;
        assert!(again.is(&given_up));
        assert!(desk.replay_restore(&caller, &key("past"), &order(9, b"s")).await.unwrap_err().is(&given_up));
    }

    // The process stopped after it took the key and before it recorded a refusal. The repeat records it and keeps the cause.
    let stopped = desk.admit(&caller, &key("stopped"), 4_000, order(9, b"s")).await.unwrap_err();
    assert!(stopped.is_without_effect());
    heads.given_up_restores.lock().clear();
    let repeat = desk.admit(&caller, &key("stopped"), 4_001, order(9, b"s")).await.unwrap_err();
    assert_eq!((repeat.code.clone(), repeat.is_without_effect()), (rtdb_cell_registers::errors::RESTORE_TARGET, true));

    // Another suspension stands than the order names. That refusal is not recorded, and a repeat stays open.
    let before = heads.given_up_restores.lock().len();
    desk.admit(&caller, &key("other"), 4_000, order(2, b"later")).await.unwrap_err();
    records.claim_route(&Cell::new("c1"), "orders", &Pool::new("p1"), db, true).await.unwrap();
    let begun = desk.replay_restore(&caller, &key("other"), &order(2, b"later")).await.unwrap_err();
    assert_eq!(begun.code, rtdb_cell_registers::errors::ACT_OUTCOME, "the order began, and its receipt has no outcome");
    let other = desk.admit(&caller, &key("other"), 4_001, order(2, b"later")).await.unwrap_err();
    assert!(!other.is_without_effect());
    assert_eq!(heads.given_up_restores.lock().len(), before);

    assert!(heads.heads.lock()[&db].3.is_suspended());
    desk.admit(&caller, &key("good"), 4_002, order(2, b"s")).await.unwrap();
    assert!(!heads.heads.lock()[&db].3.is_suspended());

    records.receipt_watermarks().create(&records.receipt_watermark_key(&Pool::new("p1")).unwrap(), &4_000).await.unwrap();
    let expired = desk.replay_restore(&caller, &key("never"), &order(2, b"never")).await.unwrap_err();
    assert_eq!(expired.code, rtdb_cell_registers::errors::receipt_expired().code, "the receipt of an expired key may be gone");
}

#[tokio::test]
async fn an_applied_restore_replays_its_unfinished_receipt_after_suspension() {
    let (records, heads, acts, _, desk) = harness();
    let db = Db(Uuid::from_u128(402));
    records.create_named(&Cell::new("c1"), db, &NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    let pool = Pool::new("p1");
    let caller = CallerScope::Pool { principal: "alice".into(), pool: pool.clone() };
    let key = ReceiptKey { issued_at_millis: 4_000, principal: "alice".into(), key: "restore-before-suspend".into() };
    let request = LifecycleRequest::Restore {
        custody_edep: None,
        name: Some(DatabaseName::parse("orders").unwrap()),
        pool: pool.clone(),
        db,
        target: TerminalCut { position: 8, time_micros: None },
        statement: RestoreStatement { restored: db, basis: RestoreBasis::Standalone { last_commit: 15 } },
        sender: rtdb_cell_registers::standing::SuspensionParty::operator("operator"),

    };
    heads.insert_live(db, 4, 15, 3);
    *heads.fail_next_exact_report.lock() = true;
    let lost = desk.admit(&caller, &key, 4_000, request.clone()).await.unwrap_err();
    assert_eq!(lost.code, rtdb_cell_registers::errors::ACT_OUTCOME);
    let stored_key = records.receipt_key(&pool, &key).unwrap();
    let pending = records.receipts().read(&stored_key).await.unwrap().unwrap().value;
    assert!(pending.outcome.is_none());
    let receipt = heads.restores.lock().values().next().cloned().unwrap();
    let recorded = desk.replay_restore(&caller, &key, &request).await.unwrap();
    assert!(matches!(recorded, Some(LifecycleOutcome::Restored { writer_epoch: 4, .. })), "the record answers a repeat whose reply was lost");

    let id = SuspensionId { database_id: db.0, writer_epoch: 4, retry_key: b"suspend".to_vec(), began_by: rtdb_cell_registers::standing::SuspensionParty::caller("owner") };
    assert!(matches!(acts.suspend(db, id).await.unwrap(), LifecycleOutcome::Suspended { .. }));
    let suspended_head = heads.heads.lock()[&db].clone();
    let replayed = desk.admit(&caller, &key, 4_001, request).await.unwrap();

    assert_eq!(replayed, LifecycleOutcome::Restored {
        database: db, writer_epoch: 4, marker_position: 16, receipt: Some(Box::new(receipt)),
    });
    assert_eq!(records.receipts().read(&stored_key).await.unwrap().unwrap().value.outcome, Some(replayed));
    assert_eq!(heads.heads.lock()[&db], suspended_head);
}

#[derive(Default)]
struct RecordingPoolWork {
    ops: Mutex<Vec<String>>,
    collection_pending: Mutex<usize>,
    /// The erase follow-ups whose owner's witness is recorded.
    settled: Mutex<BTreeSet<rtdb_history::attachment::due::AfterErase>>,
    scope_left: Mutex<Option<rtdb_cell::peer::HoldCloseOutcome>>,
    /// Whether staging of the erase's family still holds an erased unit or an unretired payload key (SHARD-v2 R53).
    staging_held: Mutex<bool>,
    /// Whether the erase job still waits for a root past the erase.
    unsearched: Mutex<bool>,
    /// Whether fork staging collection still owes unfenced physical obligations (`LogicallyClosed`).
    disposal_under_way: Mutex<std::collections::BTreeSet<Db>>,
    import_windows: Mutex<std::collections::BTreeMap<Db, rtdb_reclaim::ImportWindow>>,
}

#[async_trait]
impl rtdb_cell::node_dues::PoolDueWork for RecordingPoolWork {
    async fn serve_woken(&self, db: Db) { self.ops.lock().push(format!("serve:{db}")); }

    async fn maintain(&self, db: Db, _work: &rtdb_cell::maintenance::due_runner::MaintenanceWork) -> Result<rtdb_cell::maintenance::due_runner::FireOutcome> {
        self.ops.lock().push(format!("maintain:{db}"));
        Ok(rtdb_cell::maintenance::due_runner::FireOutcome::Done)
    }
    async fn wake_suspended_for_erases(&self, db: Db) -> Result<()> {
        self.ops.lock().push(format!("suspended_erases:{db}"));
        Ok(())
    }
    async fn parked_window(&self, _: Db) -> Result<Option<std::time::Duration>> { Ok(None) }
    async fn wake_suspended_for_finish_erase(&self, db: Db) -> Result<bool> {
        self.ops.lock().push(format!("finish_erase:{db}"));
        Ok(true)
    }
    async fn erase(&self, db: Db) -> Result<bool> {
        self.ops.lock().push(format!("erase:{db}"));
        if *self.staging_held.lock() {
            return Err(Anomaly::from_code(rtdb_erasure::errors::ERASE_STAGING_HELD, "staging still holds an erased unit"));
        }
        Ok(!*self.unsearched.lock())
    }
    async fn resume_archive(&self, db: Db, position: u64, turn: u64) -> Result<rtdb_erasure::ArchiveVisit> {
        self.ops.lock().push(format!("archive:{db}:{position}:{turn}"));
        Ok(rtdb_erasure::ArchiveVisit::Reviewed)
    }
    async fn collect(&self, db: Db) -> Result<rtdb_erasure::Collected> {
        self.ops.lock().push(format!("collect:{db}"));
        Ok(rtdb_erasure::Collected { deleted: 0, pending: *self.collection_pending.lock(), revisit: None })
    }
    async fn dispose(&self, ended: rtdb_log::ended::LogEnded) -> Result<Option<rtdb_store::register::Millis>> {
        self.ops.lock().push(format!("dispose:{}", ended.db()));
        Ok(None)
    }
    async fn close_fork_edge(&self, parent: Db, child: Db) -> Result<()> {
        self.ops.lock().push(format!("close_fork_edge:{parent}->{child}"));
        Ok(())
    }
    async fn close_fork_edge_attempt(
        &self, parent: Db, child: Db, attempt: Uuid, _: rtdb_domain::lapse::WitnessedLower,
    ) -> Result<bool> {
        self.ops.lock().push(format!("close_fork_edge_attempt:{parent}->{child}:{attempt}"));
        Ok(true)
    }
    async fn withdraw_late_birth(&self, db: Db) -> Result<bool> {
        self.ops.lock().push(format!("withdraw_late_birth:{db}"));
        Ok(!self.disposal_under_way.lock().contains(&db))
    }
    async fn import_window(&self, db: Db) -> Result<Option<rtdb_reclaim::ImportWindow>> {
        Ok(self.import_windows.lock().get(&db).copied())
    }
    async fn run_app_due(&self, db: Db, app: &rtdb_history::attachment::due::AppDue) -> Result<rtdb_cell::maintenance::due_runner::FireOutcome> {
        self.ops.lock().push(format!("app:{db}:{}", app.at_micros));
        Ok(rtdb_cell::maintenance::due_runner::FireOutcome::Done)
    }
    async fn after_erase_owed(&self, _issuer: Db, after: &rtdb_history::attachment::due::AfterErase) -> Result<bool> {
        Ok(!self.settled.lock().contains(after))
    }
    async fn after_erase(&self, issuer: Db, after: &rtdb_history::attachment::due::AfterErase) -> Result<()> {
        self.ops.lock().push(format!("after_erase:{issuer}:{}", after.position));
        self.settled.lock().insert(after.clone());
        Ok(())
    }
    async fn hold_fence_close(&self, issuer: rtdb_history::attachment::due::HoldFenceClose) -> Result<rtdb_cell::peer::HoldCloseOutcome> {
        self.ops.lock().push(format!("hold_fence_close:{}", Db(issuer.0)));
        Ok(self.scope_left.lock().take().unwrap_or(rtdb_cell::peer::HoldCloseOutcome::Nothing))
    }
    async fn destroy_frames(&self, issuer: Db, position: u64, member: Db) -> Result<rtdb_cell::maintenance::due_runner::FireOutcome> {
        self.ops.lock().push(format!("destroy_frames:{issuer}:{position}:{member}"));
        Ok(rtdb_cell::maintenance::due_runner::FireOutcome::Done)
    }
    async fn hold_close_now(&self, _issuer: Db) -> Result<rtdb_value::timestamp::Timestamp> {
        Ok(rtdb_value::timestamp::Timestamp(0))
    }
}

/// The due that asked is dropped while the seat is written, as after a lost claim. The act goes on to the step after its seat,
/// so no writer stays seated that nothing serves or parks.
#[tokio::test]
async fn a_wake_of_a_dropped_due_runs_to_its_end() {
    use rtdb_history::attachment::due::{AfterErase, DuePurpose};

    let db = Db(Uuid::from_u128(708));
    for (purpose, last) in [
        (DuePurpose::RowExpiry { at_micros: 0 }, format!("serve:{db}")),
        (DuePurpose::AfterErase(AfterErase::router_retirement(db.0, 4)), format!("after_erase:{db}:4")),
    ] {
        let (_records, heads, _acts, work, _executor, runner) = due_harness();
        heads.insert_live(db, 2, 10, 1);
        let gate = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
        *heads.seat_gate.lock() = Some(Arc::clone(&gate));
        {
            let fired = runner.fire_purpose(db, &purpose);
            tokio::pin!(fired);
            tokio::select! {
                biased;
                outcome = &mut fired => panic!("the seat is held: {outcome:?}"),
                () = gate.0.notified() => {}
            }
        }
        assert!(heads.wakes.lock().is_empty());
        gate.1.notify_one();
        tokio::time::timeout(Duration::from_secs(10), async {
            while !work.ops.lock().contains(&last) { tokio::task::yield_now().await; }
        }).await.expect("the act ends without the due");
        assert_eq!(*heads.wakes.lock(), [db]);
    }
}

#[tokio::test]
async fn a_router_retirement_wakes_its_cold_issuer_once() {
    use rtdb_history::attachment::due::{AfterErase, DuePurpose};
    use rtdb_cell::maintenance::due_runner::FireOutcome;

    let (_records, heads, _acts, work, _executor, runner) = due_harness();
    let db = Db(Uuid::from_u128(706));
    heads.insert_live(db, 2, 10, 1);

    assert_eq!(runner.fire_purpose(db, &DuePurpose::Erase { due_at_micros: None }).await.unwrap(), FireOutcome::Done);
    assert!(heads.wakes.lock().is_empty());

    let purpose = DuePurpose::AfterErase(AfterErase::router_retirement(db.0, 4));
    assert_eq!(runner.fire_purpose(db, &purpose).await.unwrap(), FireOutcome::Done);
    assert_eq!(*heads.wakes.lock(), vec![db]);
    assert_eq!(work.ops.lock().iter().filter(|op| op.starts_with("after_erase:")).count(), 1);

    heads.wakes.lock().clear();
    assert_eq!(runner.fire_purpose(db, &purpose).await.unwrap(), FireOutcome::Done);
    assert!(heads.wakes.lock().is_empty());
    assert_eq!(work.ops.lock().iter().filter(|op| op.starts_with("after_erase:")).count(), 1);
}

/// The successor of a lost reader reads the same condemned files, so the rewrite passes to it, along a chain of losses too.
#[tokio::test]
async fn a_lost_reader_hands_its_rewrite_to_its_successor_and_a_dropped_one_to_nobody() {
    use rtdb_history::attachment::due::{AfterErase, DuePurpose};
    use rtdb_cell::maintenance::{due_queue::DueMarker, due_runner::FireOutcome};

    let registers = rtdb_cell::maintenance::due_store::DueStore::in_memory();
    let (_records, heads, _acts, work, _executor, runner) = due_harness_on(registers.clone());
    let [issuer, reader, second, last] = [711, 712, 713, 714].map(|id| Db(Uuid::from_u128(id)));
    let owed = |reader: Db| {
        AfterErase::rewrite_condemned(issuer.0, 4, reader.0, "c1".to_owned(), rtdb_value::timestamp::Timestamp(9_000_000))
    };
    let end = |db: Db, decision| heads.heads.lock().insert(db, (4, 9, 1, Standing::Ended(decision)));
    end(reader, TerminalDecision::Lost { successor: second.0, end_position: 9 });
    end(second, TerminalDecision::Lost { successor: last.0, end_position: 9 });
    heads.insert_live(last, 2, 10, 1);

    let pool = Pool::new("p1");
    for (lost, successor) in [(reader, second), (second, last)] {
        assert_eq!(runner.fire_purpose(lost, &DuePurpose::AfterErase(owed(lost))).await.unwrap(), FireOutcome::Superseded);
        assert_eq!(
            registers.timers().markers_of(&pool, &successor.to_string()).await.unwrap(),
            [DueMarker::after_erase(pool.clone(), successor, &owed(successor))],
        );
    }
    assert!(work.ops.lock().is_empty(), "a lost reader runs nothing");
    assert_eq!(runner.fire_purpose(last, &DuePurpose::AfterErase(owed(last))).await.unwrap(), FireOutcome::Done);
    assert_eq!(*work.ops.lock(), [format!("after_erase:{last}:4")]);

    let dropped = Db(Uuid::from_u128(715));
    end(dropped, TerminalDecision::Dropped { end_position: 9 });
    assert_eq!(runner.fire_purpose(dropped, &DuePurpose::AfterErase(owed(dropped))).await.unwrap(), FireOutcome::Superseded);
    assert_eq!(work.ops.lock().len(), 1);
}

#[tokio::test]
async fn hold_close_wakes_only_its_issuer_and_retries_unreachable_home() {
    use rtdb_history::attachment::due::{DuePurpose, HoldFenceClose, ScopeJobDue};
    use rtdb_cell::maintenance::due_runner::FireOutcome;
    use rtdb_cell::peer::HoldCloseOutcome;

    let registers = rtdb_cell::maintenance::due_store::DueStore::in_memory();
    let (_records, heads, _acts, work, _executor, runner) = due_harness_on(registers);
    let issuer = Db(Uuid::from_u128(720));
    let sibling = Db(Uuid::from_u128(721));
    heads.insert_live(issuer, 2, 10, 1);
    heads.insert_live(sibling, 2, 10, 1);
    let purpose = DuePurpose::ScopeJob { due: ScopeJobDue::HoldFenceClose(HoldFenceClose(issuer.0)), at_micros: 0 };
    *work.scope_left.lock() = Some(HoldCloseOutcome::Elsewhere);

    assert_eq!(runner.fire_purpose(sibling, &purpose).await.unwrap_err().code, rtdb_cell_registers::errors::DUE_KEY);
    assert!(heads.wakes.lock().is_empty());
    assert_eq!(runner.fire_purpose(issuer, &purpose).await.unwrap(), FireOutcome::Later { at: 5_000 });
    assert_eq!(runner.fire_purpose(issuer, &purpose).await.unwrap(), FireOutcome::Done);
    assert!(heads.wakes.lock().iter().all(|db| *db == issuer));
    assert!(!heads.wakes.lock().is_empty());
    assert_eq!(*work.ops.lock(), vec![format!("hold_fence_close:{issuer}"); 2]);
}

/// SHARD-v2 R53 (unrun): while staging holds an erased unit or an unretired payload key, the erase job fails retryably
/// (`erase-staging-held`), so the erase due stays armed and fires the pass again, waking no database; once staging clears the
/// same due runs the pass to its end and is done. A pass that found no root past the erase to search keeps the due as well, and
/// counts as no failure.
#[tokio::test]
async fn an_erase_job_held_by_staging_fires_again_and_settles_once_staging_clears() {
    use rtdb_history::attachment::due::DuePurpose;
    use rtdb_cell::maintenance::due_runner::FireOutcome;

    let (_records, heads, _acts, work, _executor, runner) = due_harness();
    let db = Db(Uuid::from_u128(708));
    heads.insert_live(db, 2, 10, 1);
    let purpose = DuePurpose::Erase { due_at_micros: None };

    *work.staging_held.lock() = true;
    for attempt in 1..=3 {
        let held = runner.fire_purpose(db, &purpose).await.expect_err("the held pass fails, so the due is not retired");
        assert_eq!(held.code.name, rtdb_erasure::errors::ERASE_STAGING_HELD.name);
        assert_eq!(work.ops.lock().iter().filter(|op| op.starts_with("erase:")).count(), attempt, "each fire runs the pass again");
    }
    assert!(heads.wakes.lock().is_empty(), "the held erase job wakes no database");

    *work.staging_held.lock() = false;
    *work.unsearched.lock() = true;
    assert_eq!(runner.fire_purpose(db, &purpose).await.unwrap(), FireOutcome::NotYet, "the next root is still to be searched");
    *work.unsearched.lock() = false;
    assert_eq!(runner.fire_purpose(db, &purpose).await.unwrap(), FireOutcome::Done, "the pass settles once staging cleared");
    assert_eq!(work.ops.lock().iter().filter(|op| op.starts_with("erase:")).count(), 5);
}

#[tokio::test]
async fn collection_due_retries_held_retirements_without_waking_the_database() {
    use rtdb_history::attachment::due::DuePurpose;
    use rtdb_cell::maintenance::due_runner::FireOutcome;

    let (_records, heads, _acts, work, _executor, runner) = due_harness();
    let db = Db(Uuid::from_u128(705));
    let purpose = DuePurpose::Collect { due_at_micros: None };

    *work.collection_pending.lock() = 1;
    assert_eq!(runner.fire_purpose(db, &purpose).await.unwrap(), FireOutcome::NotYet);
    *work.collection_pending.lock() = 0;
    assert_eq!(runner.fire_purpose(db, &purpose).await.unwrap(), FireOutcome::Done);
    assert!(heads.wakes.lock().is_empty());
}

#[tokio::test]
async fn a_reviewed_live_archive_keeps_its_exact_due_without_a_writer() {
    use rtdb_history::attachment::due::{AfterErase, DuePurpose};
    use rtdb_cell::maintenance::due_runner::FireOutcome;

    let (_records, heads, _acts, work, _executor, runner) = due_harness();
    let db = Db(Uuid::from_u128(705));
    let purpose = DuePurpose::AfterErase(AfterErase::review_archive(db.0, 8));
    assert!(runner.fire_purpose(Db(Uuid::from_u128(706)), &purpose).await.is_err());
    assert!(matches!(runner.fire_purpose(db, &purpose).await.unwrap(), FireOutcome::Later { .. }));
    assert_eq!(*work.ops.lock(), [format!("archive:{db}:8:0")]);
    assert!(heads.wakes.lock().is_empty());
}

fn test_pool_log() -> rtdb_log::PoolLog {
    use logkeeper_contract::NodeId;
    use logkeeper_testkit::MemoryLog;
    use rtdb_log::log_address;

    let world = MemoryLog::world(Duration::from_millis(100));
    let scope = rtdb_log::memory::named("c1", "p1");
    let verifier = world.lock().unwrap().identities();
    let handle = MemoryLog::handle(&world, [1; 32], NodeId(1), log_address::cluster(&scope.cell), log_address::group_id(&scope.pool));
    rtdb_log::PoolLog::over(rtdb_effects::system::monotonic(), Arc::new(handle), world.lock().unwrap().segment_keys(), verifier, rtdb_log::CellLimits::TEST_DEFAULT, scope)
}

struct EveryShard;

impl rtdb_cell::maintenance::due_runner::ShardOwnership for EveryShard {
    fn owns(&self, _rank_key: &str, _now: rtdb_store::register::Millis) -> bool { true }
}

struct NoControlProcess;

#[async_trait::async_trait]
impl rtdb_cell::node_dues::RegisterDisposal for NoControlProcess {
    async fn dispose(&self, claimed: &rtdb_cell::maintenance::due_queue::DueMarker) -> rtdb_value::error::Result<rtdb_cell::maintenance::due_runner::Disposal> {
        Err(rtdb_value::error::Anomaly::from_code(rtdb_cell_registers::errors::REGISTER_DISPOSAL_UNAVAILABLE,
            format!("No control process answers {} in this harness", claimed.key())))
    }
}

type DueHarness = (
    ControlRecords,
    Arc<FakeHeads>,
    Arc<LifecycleActs>,
    Arc<RecordingPoolWork>,
    Arc<rtdb_cell::node_dues::NodeDueExecutor>,
    Arc<rtdb_cell::maintenance::due_runner::DueRunner>,
);

fn due_harness() -> DueHarness { due_harness_on(rtdb_cell::maintenance::due_store::DueStore::in_memory()) }

fn due_harness_on(registers: rtdb_cell::maintenance::due_store::DueStore) -> DueHarness {
    due_harness_recording(registers, Arc::default())
}

fn due_harness_recording(
    registers: rtdb_cell::maintenance::due_store::DueStore, incidents: Arc<rtdb_observe::recording::IncidentRecorder>,
) -> DueHarness {
    let records = registers.control_records();
    let heads = Arc::new(FakeHeads::default());
    let acts = Arc::new(LifecycleActs::new(rtdb_effects::system::monotonic(),
        Cell::new("c1"),
        Pool::new("p1"),
        Arc::new(Residency::new(64, 16)),
        records.clone(),
        heads.clone(),
        heads.clone(),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    ));
    let work = Arc::new(RecordingPoolWork::default());
    let executor = Arc::new(rtdb_cell::node_dues::NodeDueExecutor::new(rtdb_cell::node_dues::NodeDueParts {
        cell: Cell::new("c1"),
        pool: Pool::new("p1"),
        acts: acts.clone(),
        pool_acts: Arc::new(DirectDispatcher { acts: acts.clone(), dispatches: Mutex::default() }),
        monotonic: rtdb_effects::system::effects().monotonic().clone(),
        registers: registers.clone(),
        memory: rtdb_budget::memory::MemoryBudget::new(1 << 20),
        log: test_pool_log(),
        work: work.clone(),
        wall: rtdb_effects::system::wall(),
        disposal: Arc::new(NoControlProcess),
        incidents,
    }));
    let runner = Arc::new(rtdb_cell::maintenance::due_runner::DueRunner::new(rtdb_cell::maintenance::due_runner::DueRunnerParts {
        budget: Default::default(),
        cell: Cell::new("c1"),
        pool: Pool::new("p1"),
        node: rtdb_store::register::NodeId::new("n1"),
        monotonic: rtdb_effects::system::monotonic(),
        wall: rtdb_effects::system::wall(),
        config: rtdb_cell::maintenance::due_runner::DueRunnerConfig::standard(logkeeper_law::ClockBounds::DEFAULT).unwrap(),
        registers,
        executor: executor.clone(),
        ownership: Arc::new(EveryShard),
        claims: Arc::default(),
    }));
    (records, heads, acts, work, executor, runner)
}

/// The caller that began a restore is gone. The next due of the database finishes it, and a restore that cannot be finished
/// yet fails the due, which then waits longer each time.
#[tokio::test]
async fn a_due_finishes_the_restore_that_hides_its_head() {
    use rtdb_history::attachment::due::DuePurpose;
    use rtdb_cell::maintenance::due_runner::{DueExecutor, FireOutcome, HeadFireState};

    let incidents = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
    let (_records, heads, _acts, _work, executor, runner) =
        due_harness_recording(rtdb_cell::maintenance::due_store::DueStore::in_memory(), Arc::clone(&incidents));
    let now = rtdb_cell_registers::timing::wall_millis(rtdb_effects::system::wall().as_ref());
    let [waited, left] = [609, 610].map(|id| Db(Uuid::from_u128(id)));
    for db in [waited, left] { heads.insert_live(db, 2, 10, 1); }

    heads.hidden_dbs.lock().insert(waited, false);
    let refused = executor.head_state(waited).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_registers::errors::ACT_OUTCOME);
    assert!(heads.hidden_dbs.lock().contains_key(&waited), "nothing is guessed while the keepers are silent");
    assert!(executor.settle_restore(waited, now - 3_000_000).await.is_err());
    assert!(incidents.take().is_empty(), "nobody is told within the first hour");
    assert!(executor.settle_restore(waited, now - 3_600_000).await.is_err());
    let told = incidents.take();
    let [unfinished] = told.as_slice() else { panic!("one incident: {told:?}") };
    assert_eq!(unfinished.kind, rtdb_cell::node_dues::RESTORE_UNFINISHED_TOTAL);
    assert_eq!(unfinished.database, Some(waited.to_string()));
    assert!(unfinished.detail.contains(rtdb_cell_registers::errors::ACT_OUTCOME.name), "the last error is the cause: {}", unfinished.detail);
    heads.hidden_dbs.lock().insert(waited, true);
    assert_eq!(executor.settle_restore(waited, 0).await.unwrap(), FireOutcome::Done);
    assert!(heads.hidden_dbs.lock().is_empty());
    assert_eq!(executor.head_state(waited).await.unwrap(), HeadFireState::Cold);
    assert_eq!(executor.settle_restore(waited, 0).await.unwrap(), FireOutcome::Done, "a leftover due does nothing");
    assert!(incidents.take().is_empty(), "a due that finds nothing to finish tells nobody");
    assert!(heads.wakes.lock().is_empty());

    heads.hidden_dbs.lock().insert(left, true);
    let expiry = DuePurpose::RowExpiry { at_micros: 0 };
    assert_eq!(runner.fire_purpose(left, &expiry).await.unwrap(), FireOutcome::Done);
    assert_eq!(*heads.wakes.lock(), [left], "the expiry wakes the restored database");
}

/// The caller that selected a Resume is gone, and nobody asks for the database. Its next due finishes the Resume.
#[tokio::test]
async fn a_due_finishes_the_resume_that_its_caller_left() {
    use rtdb_cell::maintenance::due_runner::{DueExecutor, HeadFireState};
    use rtdb_cell_registers::standing::{ResumeOrder, ResumeSelection, Service, SuspensionCut, SuspensionParty};

    let (_records, heads, _acts, _work, executor, _runner) = due_harness();
    let db = Db(Uuid::from_u128(611));
    let cut = SuspensionCut { head_position: 10, cut_version: rtdb_storage_encoding::coord::Version(10), head_version: 6, time_micros: None, frame_digest: None };
    let resuming = Standing::Live {
        service: Service::Resuming {
            identity: SuspensionId { database_id: db.0, writer_epoch: 1, retry_key: b"s".to_vec(), began_by: SuspensionParty::caller("owner") },
            retired_through: 1,
            selected: Box::new(ResumeSelection {
                order: ResumeOrder {
                    key: ReceiptKey { issued_at_millis: 1, principal: "owner".into(), key: "resume".into() },
                    fingerprint: [2; 32], retry_key: vec![3; 16],
                },
                pool: Pool::new("p1"), fence: cut, cut, verified_through: 10, successor_epoch: 8,
                fence_sealed: None, sealed: None, due: DueSet::empty(),
            }),
        },
        quarantine: None,
        retired_move: None, unbound: false,
    };
    heads.heads.lock().insert(db, (7, 10, 1, resuming));

    assert_eq!(executor.head_state(db).await.unwrap(), HeadFireState::Hot);
    let (version, _, epoch, standing) = heads.heads.lock()[&db].clone();
    assert_eq!((version, epoch), (9, 8));
    assert!(matches!(standing, Standing::Live { service: Service::Serving { resumed: Some(_), .. }, .. }));
}

async fn the_unbound_timer_finishes_a_birth_that_its_caller_can_continue_and_never_spends_its_id() {
    use rtdb_history::attachment::due::DuePurpose;
    use rtdb_cell::maintenance::due_runner::FireOutcome;
    use rtdb_cell_registers::records::{Provisioned, RetryId, RouteClaim};

    let (records, heads, _acts, _work, _executor, runner) = due_harness();
    let (cell, pool) = (Cell::new("c1"), Pool::new("p1"));
    let reserved = |name: &str, pool: &str, held_until_micros: Option<i64>| NamedRecord {
        provisioned: Some(Provisioned {
            owner: RetryId::new("alice", b"monday"), request: "aa".into(), pool: Pool::new(pool), stale_work_bound_micros: None, held_until_micros,
        }),
        ..NamedRecord::new(name, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    };
    let timer = DuePurpose::Unbound { at_micros: 0 };
    let ended = |db: Db| matches!(heads.heads.lock().get(&db).unwrap().3, Standing::Ended(TerminalDecision::Dropped { .. }));

    // Born, but the attempt stopped before the name.
    let born = Db(Uuid::from_u128(901));
    records.create_named(&cell, born, &reserved("orders", "p1", Some(9_000))).await.unwrap();
    heads.insert_born(born, 1, 0, 1);
    assert_eq!(runner.fire_purpose(born, &timer).await.unwrap(), FireOutcome::Superseded);
    assert!(!ended(born));
    assert!(!heads.heads.lock().get(&born).unwrap().3.is_unbound(), "the timer publishes it");
    assert_eq!(records.name(&pool, "orders").await.unwrap().unwrap().value.serving(), Some(born));
    assert_eq!(records.read_named_route(&cell, "orders").await.unwrap().unwrap().value.database, born);

    // Unborn: the id stays open for its caller.
    let unborn = Db(Uuid::from_u128(902));
    records.create_named(&cell, unborn, &reserved("billing", "p1", Some(9_000))).await.unwrap();
    assert!(matches!(runner.fire_purpose(unborn, &timer).await.unwrap(), FireOutcome::Later { .. }), "the timer stays armed");
    assert!(!heads.retired_unborn.lock().contains(&unborn));
    assert!(heads.unborn_disposals.lock().is_empty());
    *heads.fork_time_lo.lock() = 9_000;
    assert_eq!(runner.fire_purpose(unborn, &timer).await.unwrap(), FireOutcome::Done, "but not for ever");
    assert!(heads.retired_unborn.lock().contains(&unborn));
    *heads.fork_time_lo.lock() = 0;

    // Nobody can finish these: the name went to another database, and nobody asks again for a planned id.
    let nameless = Db(Uuid::from_u128(903));
    records.bind_name(&cell, &pool, "taken", Db(Uuid::from_u128(904)), RouteClaim::Claim).await.unwrap();
    records.create_named(&cell, nameless, &reserved("taken", "p1", Some(9_000))).await.unwrap();
    let planned = Db(Uuid::from_u128(905));
    records.create_named(&cell, planned, &reserved("planned", "p1", None)).await.unwrap();
    for db in [nameless, planned] {
        heads.insert_born(db, 1, 0, 1);
        assert_eq!(runner.fire_purpose(db, &timer).await.unwrap(), FireOutcome::Done);
        assert!(ended(db));
    }
    let forgotten = Db(Uuid::from_u128(906));
    records.create_named(&cell, forgotten, &reserved("forgotten", "p1", None)).await.unwrap();
    assert_eq!(runner.fire_purpose(forgotten, &timer).await.unwrap(), FireOutcome::Done);
    assert!(heads.retired_unborn.lock().contains(&forgotten));

    // A draining pool bears nothing more, so the id does not wait for its time.
    let stranded = Db(Uuid::from_u128(907));
    records.create_named(&cell, stranded, &reserved("stranded", "p1", Some(9_000))).await.unwrap();
    assert!(matches!(runner.fire_purpose(stranded, &timer).await.unwrap(), FireOutcome::Later { .. }));
    records.drain_route_pool(&cell, &pool).await.unwrap();
    assert_eq!(runner.fire_purpose(stranded, &timer).await.unwrap(), FireOutcome::Done);
    assert!(heads.retired_unborn.lock().contains(&stranded));
}

/// The first order armed its timer in this pool and stopped before its record. The retry chose another pool.
#[tokio::test]
async fn the_unbound_timer_leaves_a_birth_that_another_pool_reserved_to_that_pool() {
    use rtdb_history::attachment::due::DuePurpose;
    use rtdb_cell::maintenance::due_runner::FireOutcome;
    use rtdb_cell_registers::records::{Provisioned, RetryId};

    let (records, heads, _acts, _work, _executor, runner) = due_harness();
    let (cell, timer) = (Cell::new("c1"), DuePurpose::Unbound { at_micros: 0 });
    *heads.fork_time_lo.lock() = 10_000;
    for (id, held_until_micros) in [(911, Some(9_000)), (912, None)] {
        let db = Db(Uuid::from_u128(id));
        // The pools share their storage, so the attempt of the other pool shows here.
        heads.begun_births.lock().insert(db);
        records.create_named(&cell, db, &NamedRecord {
            provisioned: Some(Provisioned {
                owner: RetryId::new("alice", b"monday"), request: "aa".into(), pool: Pool::new("p2"), stale_work_bound_micros: None, held_until_micros,
            }),
            ..NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
        }).await.unwrap();
        assert_eq!(runner.fire_purpose(db, &timer).await.unwrap(), FireOutcome::Superseded);
        assert!(!heads.retired_unborn.lock().contains(&db), "the birth in the other pool can still get its head");
        assert!(heads.unborn_disposals.lock().is_empty());
        assert!(records.named(&cell, db).await.unwrap().is_some());
    }
}

#[tokio::test]
async fn unbound_and_fork_expiry_retire_abandoned_unborn_births_and_protect_accepted_loss_successors() {
    use rtdb_history::attachment::due::DuePurpose;
    use rtdb_cell::maintenance::due_runner::FireOutcome;

    let (records, heads, _acts, work, _executor, runner) = due_harness();
    let parent = Db(Uuid::from_u128(800));
    let unborn = Db(Uuid::from_u128(801));
    let accepted_successor = Db(Uuid::from_u128(802));
    let pending_successor = Db(Uuid::from_u128(803));
    let lost = Db(Uuid::from_u128(804));
    let attempt = Uuid::from_u128(805);

    // The attempt stopped before it wrote anything, so its timer spends no id.
    let untouched = Db(Uuid::from_u128(807));
    assert_eq!(runner.fire_purpose(untouched, &DuePurpose::Unbound { at_micros: 0 }).await.unwrap(), FireOutcome::Superseded);
    assert!(heads.retired_unborn.lock().is_empty() && heads.unborn_disposals.lock().is_empty());

    // Unbound waits for keeper time >= at_micros before fencing an abandoned unborn birth.
    heads.begun_births.lock().insert(unborn);
    *heads.fork_time_lo.lock() = 1_000;
    assert_eq!(runner.fire_purpose(unborn, &DuePurpose::Unbound { at_micros: 5_000 }).await.unwrap(), FireOutcome::NotYet);
    assert!(!heads.retired_unborn.lock().contains(&unborn));
    let withdrawn = |db: Db| work.ops.lock().iter().filter(|op| **op == format!("withdraw_late_birth:{db}")).count();
    assert_eq!(withdrawn(unborn), 0, "an attempt that may still write is not cleaned up after");
    *heads.fork_time_lo.lock() = 5_000;
    assert_eq!(runner.fire_purpose(unborn, &DuePurpose::Unbound { at_micros: 5_000 }).await.unwrap(), FireOutcome::Done);
    assert!(heads.retired_unborn.lock().contains(&unborn));
    assert_eq!(withdrawn(unborn), 1);
    assert_eq!(*heads.unborn_disposals.lock(), vec![unborn]);

    // Accepted declared-loss successor is never ended by unbound cleanup.
    heads.insert_born(accepted_successor, 1, 5, 1);
    heads.loss_predecessors.lock().insert(accepted_successor, lost);
    heads.loss_statuses.lock().insert((lost, accepted_successor), LossSuccessorStatus::Accepted);
    assert_eq!(
        runner.fire_purpose(accepted_successor, &DuePurpose::Unbound { at_micros: 0 }).await.unwrap(),
        FireOutcome::Superseded,
    );
    assert!(matches!(heads.heads.lock().get(&accepted_successor).unwrap().3, Standing::Live { .. }));

    // A born loss successor whose seal can still land is deferred retryably instead of racing declare_lost. So is one that
    // is still unborn, because a retry under its key births it.
    heads.insert_born(pending_successor, 1, 5, 1);
    heads.loss_predecessors.lock().insert(pending_successor, lost);
    heads.loss_statuses.lock().insert((lost, pending_successor), LossSuccessorStatus::SealPending);
    let err = runner.fire_purpose(pending_successor, &DuePurpose::Unbound { at_micros: 0 }).await.unwrap_err();
    assert_eq!(err.code, rtdb_log::errors::LOG_BUSY);
    assert!(matches!(heads.heads.lock().get(&pending_successor).unwrap().3, Standing::Live { .. }));
    heads.heads.lock().remove(&pending_successor);
    let err = runner.fire_purpose(pending_successor, &DuePurpose::Unbound { at_micros: 0 }).await.unwrap_err();
    assert_eq!(err.code, rtdb_log::errors::LOG_BUSY);
    assert!(!heads.retired_unborn.lock().contains(&pending_successor));

    // Attempt-scoped ForkEdge waits for keeper time >= at_micros and dispatches close_fork_edge_attempt.
    *heads.fork_time_lo.lock() = 4_000;
    assert_eq!(
        runner.fire_purpose(unborn, &DuePurpose::ForkEdge { parent: parent.0, attempt, at_micros: 6_000 }).await.unwrap(),
        FireOutcome::NotYet,
    );
    *heads.fork_time_lo.lock() = 6_000;
    assert_eq!(
        runner.fire_purpose(unborn, &DuePurpose::ForkEdge { parent: parent.0, attempt, at_micros: 6_000 }).await.unwrap(),
        FireOutcome::Done,
    );
    assert!(work.ops.lock().iter().any(|op| op == &format!("close_fork_edge_attempt:{parent}->{unborn}:{attempt}")));
    assert_eq!(withdrawn(unborn), 2, "a fork attempt's own timer takes back what it wrote last");

    // The timer of an import attempt ends no database. It waits out the attempt, and then a disposal that is under way.
    let imported = Db(Uuid::from_u128(806));
    heads.insert_live(imported, 1, 5, 1);
    let late = DuePurpose::LateBirth { attempt, at_micros: 7_000, import: false };
    assert_eq!(runner.fire_purpose(imported, &late).await.unwrap(), FireOutcome::NotYet);
    assert_eq!(withdrawn(imported), 0);
    *heads.fork_time_lo.lock() = 7_000;
    work.disposal_under_way.lock().insert(imported);
    assert_eq!(runner.fire_purpose(imported, &late).await.unwrap(), FireOutcome::NotYet);
    work.disposal_under_way.lock().clear();
    assert_eq!(runner.fire_purpose(imported, &late).await.unwrap(), FireOutcome::Done);
    assert!(matches!(heads.heads.lock().get(&imported).unwrap().3, Standing::Live { .. }));

    // An import that recorded its birth and stopped is ended unborn once its images have ended, and not before. One that was
    // born and that Control never recorded is left to an operator.
    let (refused, unrecorded) = (Db(Uuid::from_u128(808)), Db(Uuid::from_u128(809)));
    heads.insert_live(unrecorded, 1, 5, 1);
    let images = rtdb_reclaim::ImportWindow::until(rtdb_value::timestamp::Timestamp(9_000));
    for db in [refused, unrecorded] { work.import_windows.lock().insert(db, images); }
    assert_eq!(runner.fire_purpose(refused, &late).await.unwrap(), FireOutcome::NotYet);
    assert!(!heads.retired_unborn.lock().contains(&refused), "a repeat can still bear it");
    *heads.fork_time_lo.lock() = 9_000;
    assert_eq!(runner.fire_purpose(refused, &late).await.unwrap(), FireOutcome::Done);
    assert!(heads.retired_unborn.lock().contains(&refused) && heads.unborn_disposals.lock().contains(&refused));
    assert_eq!(runner.fire_purpose(unrecorded, &late).await.unwrap(), FireOutcome::NotYet);
    assert!(!heads.retired_unborn.lock().contains(&unrecorded));

    // One whose route was never published serves nobody, so its timer stays until the route is published.
    let (cell, pool, unpublished) = (Cell::new("c1"), Pool::new("p1"), Db(Uuid::from_u128(810)));
    heads.insert_live(unpublished, 1, 5, 1);
    work.import_windows.lock().insert(unpublished, images);
    let enrolled = records.reserve_import(&cell, &pool, unpublished).await.unwrap();
    let born = rtdb_cell_registers::records::NamedRecord::at_birth(None, Some(rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap()));
    records.create_imported(&cell, unpublished, &born, &enrolled).await.unwrap().applied().unwrap();
    for keepers in [8_000, 9_000] {
        *heads.fork_time_lo.lock() = keepers;
        assert_eq!(runner.fire_purpose(unpublished, &late).await.unwrap(), FireOutcome::NotYet);
        assert_eq!(withdrawn(unpublished), 0);
    }
    records.publish_import(&cell, unpublished, &enrolled).await.unwrap();
    assert_eq!(runner.fire_purpose(unpublished, &late).await.unwrap(), FireOutcome::Done);

    // One that stopped right after it reserved its route wrote nothing in storage. Only its own timer, which waited for the end of
    // the images, spends the id, and the disposal then gives the route up.
    let whole = DuePurpose::LateBirth { attempt, at_micros: 7_000, import: true };
    let (reserved, given_back) = (Db(Uuid::from_u128(811)), Db(Uuid::from_u128(812)));
    records.reserve_import(&cell, &pool, reserved).await.unwrap();
    assert_eq!(runner.fire_purpose(reserved, &late).await.unwrap(), FireOutcome::Done);
    assert!(!heads.retired_unborn.lock().contains(&reserved), "a repeat can still bear it");
    for db in [reserved, given_back] { assert_eq!(runner.fire_purpose(db, &whole).await.unwrap(), FireOutcome::Done); }
    assert!(heads.retired_unborn.lock().contains(&reserved) && heads.unborn_disposals.lock().contains(&reserved));
    assert!(!heads.retired_unborn.lock().contains(&given_back), "nothing is held for it");

    // A create wrote its record between the look of an import and its reservation. The import stopped before it gave the route
    // up. The timer gives up that route and leaves the other database alone, whether it was born yet or not.
    for (id, born) in [(813, false), (814, true)] {
        let another = Db(Uuid::from_u128(id));
        records.create_named(&cell, another, &NamedRecord::new("another", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
        if born { heads.insert_live(another, 1, 5, 1); }
        records.reserve_import(&cell, &pool, another).await.unwrap();
        // The timer of the birth waits while the import holds the id, because a fence would refuse the import its birth.
        assert!(matches!(runner.fire_purpose(another, &DuePurpose::Unbound { at_micros: 0 }).await.unwrap(), FireOutcome::Later { .. }));
        assert_eq!(runner.fire_purpose(another, &whole).await.unwrap(), FireOutcome::Done);
        assert!(!heads.retired_unborn.lock().contains(&another) && !heads.unborn_disposals.lock().contains(&another));
        assert!(records.import_reservation(&cell, another).await.unwrap().is_none());
        assert!(records.named(&cell, another).await.unwrap().is_some());
    }
}
