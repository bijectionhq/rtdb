use std::future::Future;
use std::pin::Pin;

use parking_lot::Mutex;
use tokio::sync::Notify;
use uuid::Uuid;

use super::*;
use super::suspension::resume_unsettled;
use rtdb_cell_due::due::DuePurpose;
use crate::lifecycle::desk::{DropScope, IdClaim, LifecycleAct};
use rtdb_cell_records::records::{ControlFamily, ForkDiscard, ForkDiscardFence, ForkDisposition, MoveAdmission, MoveReservation, NamedRecord, Relocation, RouteClaim, RouteGeneration};
use rtdb_history::lineage::DatabaseClass;
use rtdb_cell_records::restore_points::RestorePoints;
use rtdb_cell_records::standing::Quarantine;
const UNAVAILABLE: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.test/unavailable", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));

#[derive(Default)]
struct TerminalCasGate {
    reached: Notify,
    proceed: Notify,
}

#[derive(Default)]
struct Trace {
    standing_refusal: Mutex<Option<Anomaly>>,
    /// The bound of a birth attempt has passed.
    outlived: Mutex<bool>,
    /// A restore that another caller left pending. It hides the head until an act settles it.
    pending_restore: Mutex<bool>,
    /// The keepers of the pending restore's own segment, when they are lost. No act but a declared loss ends it then.
    lost_restore_keepers: Mutex<Vec<u128>>,
    /// An erase ledger lost an entry, so no writer opens and nobody finishes the pending restore.
    lost_erase_entry: Mutex<bool>,
    /// The refusal of the read that would prove that nobody can finish the restore.
    receipt_refusal: Mutex<Option<Anomaly>>,
    /// Why nobody can finish the pending restore, whose ledgers and receipt are whole.
    unfinished_by: Mutex<Option<Anomaly>>,
    events: Mutex<Vec<String>>,
    reports: Mutex<Vec<ReportPosition>>,
    standing: Mutex<(u64, u64, Standing)>,
    equivocate_next: Mutex<bool>,
    fail_next_seat: Mutex<bool>,
    /// The `remaining_ms` of each `NotSilent` the next seats are refused with, oldest first.
    not_silent_seats: Mutex<Vec<u64>>,
    lose_seat_reply: Mutex<bool>,
    seat_epoch_override: Mutex<Option<u64>>,
    fail_next_exact_report: Mutex<bool>,
    fail_next_hygiene: Mutex<bool>,
    terminal_cas_gate: Mutex<Option<Arc<TerminalCasGate>>>,
    /// Holds the next seat at its write of the head.
    seat_gate: Mutex<Option<Arc<TerminalCasGate>>>,
    /// The `(version, position)` that preparing a terminal seal parks the head at.
    parks_at: Mutex<Option<(u64, u64)>>,
    /// The exact seal of a terminal cut that the heads find.
    cut_seal: Mutex<Option<KeptSeal>>,
    /// The database was born over another one's history and no writer opened it. Its first seat records the birth.
    unopened: Mutex<bool>,
    drop_evidence: Mutex<Option<DropEvidence>>,
    /// The lost database that the signed birth of each successor names.
    signed_predecessors: Mutex<std::collections::BTreeMap<Db, Db>>,
    loss_evidence: Mutex<Option<LossOrder>>,
    /// The record of the loss that the End names is damaged.
    loss_damaged: Mutex<bool>,
    surviving_cut: Mutex<Option<rtdb_cell_records::records::SurvivingCut>>,
    /// The restores that were refused for good.
    given_up: Mutex<Vec<[u8; 32]>>,
    /// Refuses the next restore as its cut is read.
    refuse_restore: Mutex<Option<Anomaly>>,
    restore_marker_lsn: Mutex<Option<u64>>,
    restore_frontier: Mutex<Option<Version>>,
    epoch: Mutex<u64>,
    births: Mutex<Vec<(Db, (BirthPlan, rtdb_history::lineage::BirthTerms))>>,
    /// The births that armed their timer.
    armed_births: Mutex<Vec<Db>>,
    windows: Mutex<Vec<(Db, Duration)>>,
    retired: Mutex<Vec<Db>>,
    /// The head slot of every fork holds an unborn fence or a drop.
    fork_spent: Mutex<bool>,
    quiet_waits: Mutex<usize>,
    derived: Mutex<Vec<(Db, Disposition)>>,
    /// The End that another node seals while an act derives the dues of the living database.
    ends_while_deriving: Mutex<Option<TerminalDecision>>,
    /// The head version that each of `derived` was read at.
    derived_at: Mutex<Vec<u64>>,
    carried: Mutex<Standing>,
    place: Mutex<Option<Place>>,
    /// Whether the database has no head.
    headless: Mutex<bool>,
    verified_bound: Mutex<Option<u64>>,
    successor_outside_bound: Mutex<bool>,
    quarantine_after_roll: Mutex<Option<Quarantine>>,
    replace_after_roll: Mutex<bool>,
    lose_roll_reply: Mutex<bool>,
    installed_roll: Mutex<Option<u64>>,
}

impl DueReporter for Trace {
    fn report<'a>(
        &'a self,
        _db: Uuid,
        position: ReportPosition,
        _set: &'a DueSet,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        if !position.is_cover() && *self.fail_next_exact_report.lock() {
            *self.fail_next_exact_report.lock() = false;
            self.events.lock().push(format!("exact-failed:v{}", position.head_version));
            return Box::pin(async { Err(Anomaly::from_code(UNAVAILABLE, "injected exact report failure")) });
        }
        let label = if position.is_cover() {
            format!("cover:v{}", position.head_version)
        } else {
            format!("exact:v{}", position.head_version)
        };
        self.events.lock().push(label);
        self.reports.lock().push(position);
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

impl Trace {
    fn require_visible_head(&self) -> Result<()> {
        if *self.pending_restore.lock() {
            return Err(rtdb_log::log_error(logkeeper_contract::Refusal::Busy));
        }
        Ok(())
    }
}

#[async_trait]
impl HeadAuthority for Trace {
    async fn birth_outlived(&self) -> Anomaly {
        if !*self.outlived.lock() { std::future::pending::<()>().await; }
        Anomaly::from_code(rtdb_cell_records::errors::ACT_OUTCOME, "The attempt outlived its bound")
    }

    async fn read_standing(&self, _db: Db) -> Result<(u64, u64, Standing)> {
        if let Some(error) = self.standing_refusal.lock().clone() { return Err(error); }
        self.require_visible_head()?;
        Ok(self.standing.lock().clone())
    }

    async fn surviving_cut(&self, _successor: Db) -> Result<Option<rtdb_cell_records::records::SurvivingCut>> {
        Ok(*self.surviving_cut.lock())
    }

    async fn base_under_lost_restore(
        &self, _db: Db, lost: Option<&crate::decide::LossEvidence>, gives_up_counters: bool, damaged: Option<&str>,
    ) -> Result<Option<(u64, u64, Standing)>> {
        if let Some(refusal) = self.receipt_refusal.lock().clone().filter(|_| !gives_up_counters) { return Err(refusal); }
        let keepers = self.lost_restore_keepers.lock().clone();
        let named = match lost {
            Some(lost) if !keepers.is_empty() && lost.keepers != keepers =>
                return Err(Anomaly::from_code(rtdb_cell_records::errors::LOSS_EVIDENCE, "the evidence names other keepers")),
            Some(_) => !keepers.is_empty(),
            None => false,
        };
        Ok((*self.pending_restore.lock() && (*self.lost_erase_entry.lock() || named
            || gives_up_counters && (damaged.is_some() || self.receipt_refusal.lock().is_some()))).then(|| self.standing.lock().clone()))
    }

    async fn settle_standing_restore(&self, _db: Db) -> Result<()> {
        if *self.pending_restore.lock() && *self.lost_erase_entry.lock() {
            return Err(Anomaly::from_code(rtdb_erase_ledger::errors::ERASE_LEDGER, "an entry is lost"));
        }
        if *self.pending_restore.lock() && !self.lost_restore_keepers.lock().is_empty() {
            return Err(Anomaly::from_code(UNAVAILABLE, "the restore's keepers do not answer"));
        }
        if *self.pending_restore.lock() && let Some(refusal) = self.unfinished_by.lock().clone().or(self.receipt_refusal.lock().clone()) {
            return Err(refusal);
        }
        *self.pending_restore.lock() = false;
        Ok(())
    }

    async fn give_up_lost_restore(&self, _db: Db, evidence: &crate::decide::LossEvidence) -> Result<bool> {
        if *self.lost_restore_keepers.lock() != evidence.keepers {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::LOSS_EVIDENCE, "the evidence names other keepers"));
        }
        *self.pending_restore.lock() = false;
        Ok(true)
    }

    async fn give_up_refused_restore(&self, _db: Db, retry_digest: [u8; 32]) -> Result<bool> {
        self.given_up.lock().push(retry_digest);
        Ok(true)
    }

    async fn restore_frontier(&self, _db: Db, expected: logkeeper_contract::HeadVersion) -> Result<RestoreFrontier> {
        let standing = self.standing.lock();
        assert_eq!(standing.0, expected.0);
        Ok(RestoreFrontier {
            version: self.restore_frontier.lock().unwrap_or(Version(standing.1)), last_commit: Version(standing.1),
            writer_epoch: WriterEpoch(*self.epoch.lock()),
        })
    }

    async fn locate(&self, _db: Db) -> Result<Option<(u64, Place)>> {
        self.require_visible_head()?;
        if *self.headless.lock() { return Ok(None); }
        let version = self.standing.lock().0;
        let place = self.place.lock().clone().unwrap_or(Place::Parked {
            version: logkeeper_contract::HeadVersion(version),
            root: bytes::Bytes::new(),
        });
        Ok(Some((version, place)))
    }

    async fn roll(&self, _db: Db, _reopening: Reopening) -> Result<Rolled> {
        self.events.lock().push("roll".into());
        Ok(Rolled::Kept)
    }

    async fn release(&self, _db: Db) {
        self.events.lock().push("release".into());
    }

    async fn fence_for_move(&self, _db: Db, target: MoveFenceTarget) -> Result<Option<Handed>> {
        self.events.lock().push(match target {
            MoveFenceTarget::AnyHeld => "fence-for-move".into(),
            MoveFenceTarget::ExpectedTenure { writer_epoch, .. } => format!("fence-for-move:e{writer_epoch}"),
            MoveFenceTarget::UnreadTenure { writer_epoch, .. } => format!("fence-unread:e{writer_epoch}"),
        });
        Ok(None)
    }

    async fn selected_drop(&self, _db: Db, version: u64) -> Result<DropEvidence> {
        assert_eq!(self.standing.lock().0, version);
        self.drop_evidence.lock().clone().ok_or_else(Anomaly::ended)
    }

    async fn resume_cut(&self, _: Db, expected_version: u64, _: SuspensionCut, _: Option<&rtdb_cell_records::standing::KeptSeal>) -> Result<ResumeCut> {
        let state = self.standing.lock();
        assert_eq!(state.0, expected_version);
        Ok(ResumeCut {
            cut: SuspensionCut { head_version: state.0, head_position: state.1, cut_version: rtdb_value::coord::Version(state.1), time_micros: None, frame_digest: None },
            sealed: None,
        })
    }

    async fn selected_loss(&self, _db: Db, version: u64) -> Result<LossOrder> {
        assert_eq!(self.standing.lock().0, version);
        if *self.loss_damaged.lock() {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::TERMINAL_EVIDENCE_DAMAGED, "damaged"));
        }
        self.loss_evidence.lock().clone().ok_or_else(Anomaly::ended)
    }

    async fn admit_loss(&self, _db: Db, version: u64, _successor: Db, evidence: &crate::decide::LossEvidence) -> Result<()> {
        assert_eq!(self.standing.lock().0, version);
        crate::decide::check_loss_evidence(evidence)
    }

    async fn apply_seal(&self, _db: Db, op: SealOp) -> std::result::Result<SealOutcome, Unsealed> {
        if let SealOp::PrepareMove { authority, .. } = &op {
            self.require_visible_head()?;
            let standing = &self.standing.lock().2;
            if standing.is_ended() { return Err(Anomaly::ended().into()); }
            standing.require_unquarantined(_db)?;
            if standing.retired_move(crate::lifecycle::move_fence::move_id(_db, authority)?) {
                return Err(Anomaly::from_code(rtdb_cell_records::errors::MOVE_CONFLICT, "the move was refused").into());
            }
        }
        let gates = match &op {
            SealOp::End { .. } => Some(&self.terminal_cas_gate),
            SealOp::Seat { .. } => Some(&self.seat_gate),
            _ => None,
        };
        if let Some(gates) = gates {
            let gate = gates.lock().take();
            if let Some(gate) = gate {
                gate.reached.notify_one();
                gate.proceed.notified().await;
            }
        }
        if *self.equivocate_next.lock() {
            *self.equivocate_next.lock() = false;
            self.events.lock().push("equivocated".into());
            return Ok(SealOutcome::Equivocated(EquivocationReport {
                genesis: vec![1],
                held: Some(vec![2]),
                sent: vec![3],
                recorded: false,
            }));
        }
        let mut state = self.standing.lock();
        match op {
            SealOp::RecordQuarantine { mark } => {
                state.0 += 1;
                state.2 = state.2.step(StandingEvent::RecordQuarantine(mark)).map_err(|error| error.into_anomaly())?;
                self.events.lock().push(format!("seal:v{}", state.0));
            }
            SealOp::Park { expected_version, standing } => {
                assert_eq!(state.0, expected_version);
                assert_eq!(state.2, standing);
                state.0 += 1;
                self.events.lock().push(format!("seal:v{}", state.0));
            }
            SealOp::CommitStanding { expected_version, next_standing }
            | SealOp::BeginResume { expected_version, next_standing }
            | SealOp::FinishResume { expected_version, next_standing }
            | SealOp::WithdrawResume { expected_version, next_standing } => {
                assert_eq!(state.0, expected_version, "seal expected_version mismatch");
                state.0 += 1;
                state.2 = next_standing;
                self.events.lock().push(format!("seal:v{}", state.0));
            }
            SealOp::Suspend { expected_version, identity } => {
                assert_eq!(state.0, expected_version);
                state.0 += 1;
                let cut = SuspensionCut { head_position: state.1, cut_version: rtdb_value::coord::Version(state.1), head_version: state.0, time_micros: None, frame_digest: None };
                state.2 = state.2.suspend_at(identity, cut, None)?;
                self.events.lock().push(format!("seal:v{}", state.0));
            }
            SealOp::Seat { expected_version, permit, writer_epoch, next_standing } => {
                let hot = match self.place.lock().as_ref() { Some(Place::Writer(writer)) => Some(*writer), _ => None };
                if crate::lifecycle::tenure::SealOver::admit(&[0xff; 32], state.0, hot, permit).is_none() {
                    return Err(Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, "the permit covers another head").into());
                }
                let not_silent = { let mut refusals = self.not_silent_seats.lock(); (!refusals.is_empty()).then(|| refusals.remove(0)) };
                if let Some(remaining_ms) = not_silent {
                    self.events.lock().push(format!("not-silent:{remaining_ms}"));
                    return Err(crate::lifecycle::seats::seat_refused(_db, logkeeper_contract::Refusal::NotSilent { remaining_ms }).into());
                }
                if *self.lost_erase_entry.lock() {
                    return Err(Anomaly::from_code(rtdb_erase_ledger::errors::ERASE_LEDGER, "an entry is lost").into());
                }
                if *self.fail_next_seat.lock() {
                    *self.fail_next_seat.lock() = false;
                    self.events.lock().push(format!("seat-failed:e{writer_epoch}"));
                    return Err(Anomaly::from_code(UNAVAILABLE, "injected seat failure").into());
                }
                assert_eq!(state.0, expected_version, "seat expected_version mismatch");
                state.0 += 1;
                if std::mem::take(&mut *self.unopened.lock()) { state.1 += 1; }
                state.2 = next_standing;
                *self.epoch.lock() = self.seat_epoch_override.lock().take().unwrap_or(state.0);
                self.events.lock().push(format!("seat:v{}:e{writer_epoch}", state.0));
                if *self.lose_seat_reply.lock() {
                    *self.lose_seat_reply.lock() = false;
                    *self.place.lock() = Some(Place::Here);
                    return Err(resume_unsettled().into());
                }
            }
            SealOp::Drop { expected_version, evidence, .. } | SealOp::DropUnderRestore { expected_version, evidence, .. } => {
                assert_eq!(state.0, expected_version);
                *self.pending_restore.lock() = false;
                state.0 += 1;
                state.2 = Standing::Ended(TerminalDecision::Dropped { end_position: state.1 });
                *self.drop_evidence.lock() = Some(evidence);
                self.events.lock().push(format!("end:v{}", state.0));
            }
            SealOp::End { expected_version, decision } => {
                if state.0 != expected_version {
                    return Err(Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, "The head moved before End").into());
                }
                state.0 += 1;
                state.2 = Standing::Ended(decision);
                self.events.lock().push(format!("end:v{}", state.0));
            }
            SealOp::Restore { expected_version, target_position, admitted, .. } => {
                if let Some(refused) = self.refuse_restore.lock().take() { return Err(refused.into()); }
                assert_eq!(state.0, expected_version, "restore expected_version mismatch");
                let restored = state.2.after_restore(*self.epoch.lock())?;
                assert_eq!(restored.is_some(), admitted.ends_suspension());
                state.0 += 1;
                state.1 = (*self.restore_marker_lsn.lock()).unwrap_or(target_position.0);
                if let Some(next) = restored { state.2 = next; }
                self.events.lock().push(format!("restore:v{}:@{target_position}", state.0));
            }
            SealOp::PrepareMove { .. } => {
                self.events.lock().push(format!("prepare-move:v{}", state.0));
            }
            SealOp::RefuseMove { .. } => {
                state.0 += 1;
                self.events.lock().push(format!("refuse-move:v{}", state.0));
            }
            SealOp::Adopt { from_pool, .. } => {
                state.0 += 1;
                state.2 = self.carried.lock().clone();
                self.events.lock().push(format!("adopt:v{}:{from_pool}", state.0));
            }
            SealOp::DeclareLost { expected_version, end_position, order } => {
                assert_eq!(state.0, expected_version, "declared-loss expected_version mismatch");
                assert!(order.evidence.is_complete(), "a declared loss carries complete operator evidence");
                state.0 += 1;
                state.2 = Standing::Ended(TerminalDecision::Lost { successor: order.successor.0, end_position });
                *self.loss_evidence.lock() = Some(*order);
                self.events.lock().push(format!("lost:v{}", state.0));
            }
        }
        Ok(SealOutcome::Sealed { version: state.0, lsn: state.1, writer_epoch: *self.epoch.lock() })
    }

    async fn birth(
        &self, db: Db, plan: BirthPlan, terms: rtdb_history::lineage::BirthTerms, admission: BirthAdmission,
    ) -> Result<Born> {
        let mut births = self.births.lock();
        if let Some(index) = births.iter().position(|(born, _)| *born == db) {
            if admission == BirthAdmission::Fresh {
                return Err(Anomaly::from_code(rtdb_cell_records::errors::CLAIMED_ID_TAKEN, format!("{db} is used")));
            }
            // The birth object is immutable, so storage refuses another plan or other terms under the same id.
            if births[index].1 != (plan, terms) {
                return Err(Anomaly::from_code(rtdb_blob::error::IMMUTABLE_OBJECT_CONFLICT, format!("{db} was born of another plan")));
            }
            self.events.lock().push(format!("birth-replayed:{db}"));
        } else {
            births.push((db, (plan, terms)));
            self.events.lock().push(format!("birth:{db}"));
        }
        Ok(Born { version: 1, lsn: 0, writer_epoch: 1, birth_bytes: db.0.as_bytes().to_vec(), loss_cut: None })
    }

    async fn prepare_fork(
        &self, child: Db, parent: rtdb_cell_records::records::Rebuildable, fork: PreparedFork,
        record: futures::future::BoxFuture<'_, Result<()>>,
    ) -> Result<Born> {
        record.await?;
        let terms = fork.terms();
        self.birth(
            child,
            BirthPlan::Forked {
                parent,
                cut_position: fork.cut.position,
                filter: fork.filter,
                window: fork.window,
                custody_edep: fork.custody_edep,
                kept_by: None,
            },
            terms,
            BirthAdmission::Replay,
        )
        .await
    }

    async fn require_unused_media(&self, db: Db) -> Result<()> {
        if self.births.lock().iter().any(|(born, _)| *born == db) {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::CLAIMED_ID_TAKEN, format!("{db} is used")));
        }
        Ok(())
    }

    async fn derive(&self, db: Db, disposition: Disposition) -> Result<DueSet> {
        // A pending restore still changes the dues of a head that lives on.
        if !matches!(disposition, Disposition::Ended(_)) { self.require_visible_head()?; }
        self.derived.lock().push((db, disposition));
        self.derived_at.lock().push(self.standing.lock().0);
        if let Some(end) = self.ends_while_deriving.lock().take() {
            let mut state = self.standing.lock();
            state.0 += 1;
            state.2 = Standing::Ended(end);
        }
        Ok(DueSet::empty())
    }

    async fn append_history_window(&self, db: Db, window: Duration) -> Result<u64> {
        self.windows.lock().push((db, window));
        self.events.lock().push(format!("window:{}", window.as_secs()));
        let mut state = self.standing.lock();
        state.1 += 1;
        Ok(state.1)
    }

    async fn edit_census_register(&self, _db: Db, _declaration: CensusRegister) -> Result<()> {
        self.events.lock().push("census".into());
        Ok(())
    }


    async fn lost_erases(&self, _db: Db) -> Result<crate::lifecycle::desk::LostErases> { Ok(Default::default()) }
    async fn loss_holds(&self, _: Db) -> Result<Option<crate::lifecycle::desk::LossHolds>> { Ok(None) }
    async fn decide_loss_holds(
        &self, _: rtdb_reclaim_ledger::collection::AdmittedLossDecision,
    ) -> Result<crate::lifecycle::desk::LossHoldsAnswer> { Ok(crate::lifecycle::desk::LossHoldsAnswer::NotOpen) }
    async fn restore_points(&self, _db: Db) -> Result<RestorePoints> {
        self.events.lock().push("points".into());
        Ok(RestorePoints {
            last_commit: Version(9),
            readable_floor: rtdb_cell_records::restore_points::ReadableFloor { system_time_micros: 5, history_window_secs: 60 },
            restorable: rtdb_cell_records::restore_points::RestorableRange { from_micros: 5, through_micros: 9 },
        })
    }

    async fn verify_quarantine_bound(&self, _db: Db, evidence: &QuarantineEvidenceRecord, seal: &[u8]) -> Result<u64> {
        assert_eq!(evidence.held.as_deref(), Some(seal), "only the held seal is verified");
        self.events.lock().push("verify-bound".into());
        self.verified_bound.lock().ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::QUARANTINE_EVIDENCE, "not resealed"))
    }

    async fn install_quarantine_successor(
        &self,
        _db: Db,
        _evidence: &QuarantineEvidenceRecord,
        _seal: &[u8],
        expected_version: u64,
    ) -> Result<u64> {
        if *self.successor_outside_bound.lock() {
            self.events.lock().push("successor-outside-bound".into());
            return Err(Anomaly::from_code(rtdb_cell_records::errors::QUARANTINE_OUTSIDE_BOUND, "no exact successor"));
        }
        let verified_through = self.verified_bound.lock().unwrap();
        assert_eq!(self.standing.lock().0, expected_version);
        if let Some(revision) = *self.installed_roll.lock() {
            assert_eq!(revision, expected_version);
            self.events.lock().push(format!("reopen-successor:v{revision}"));
            return Ok(revision);
        }
        self.events.lock().push(format!("install-successor:@{verified_through}"));
        let revision = expected_version + 1;
        self.standing.lock().0 = revision;
        *self.installed_roll.lock() = Some(revision);
        if std::mem::take(&mut *self.lose_roll_reply.lock()) {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN, "lost roll reply"));
        }
        if let Some(replacement) = self.quarantine_after_roll.lock().take() {
            let mut state = self.standing.lock();
            state.2 = state.2.step(StandingEvent::ClearQuarantine).unwrap()
                .step(StandingEvent::RecordQuarantine(replacement)).unwrap();
            state.0 += 2;
        }
        if *self.replace_after_roll.lock() {
            self.standing.lock().0 += 1;
        }
        Ok(revision)
    }

    async fn head_view(&self, _db: Db) -> Result<Option<HeadView>> {
        self.require_visible_head()?;
        let (version, position, standing) = self.standing.lock().clone();
        Ok(Some(HeadView { version, position: rtdb_value::coord::Lsn(position), time_micros: None, writer_epoch: *self.epoch.lock(), standing }))
    }

    async fn basis_view(&self, _db: Db) -> Result<Option<HeadView>> {
        let (version, position, standing) = self.standing.lock().clone();
        Ok(Some(HeadView { version, position: rtdb_value::coord::Lsn(position), time_micros: None, writer_epoch: *self.epoch.lock(), standing }))
    }

    async fn loss_successor_status(&self, _lost: Db, successor: Db, _seals_at: Option<u64>) -> Result<LossSuccessorStatus> {
        Ok(match &self.standing.lock().2 {
            Standing::Ended(TerminalDecision::Lost { successor: named, .. }) if *named == successor.0 => LossSuccessorStatus::Accepted,
            _ => LossSuccessorStatus::Superseded,
        })
    }

    async fn verify_fork_log_cut(&self, _: Db, _: TerminalCut, _: &[u8]) -> Result<()> { Ok(()) }

    async fn fork_birth(&self, child: Db) -> Result<Option<Vec<u8>>> {
        Ok(self.births.lock().iter().any(|(born, _)| *born == child).then(|| child.0.as_bytes().to_vec()))
    }

    async fn fork_time(&self, _minimum: rtdb_cell_records::timing::ValidatedClockBounds) -> Result<rtdb_cell_records::timing::ForkTimeWitness> {
        rtdb_cell_records::timing::ForkTimeWitness::from_validated(
            100,
            200,
            rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT,
            rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT,
        )
    }

    async fn resolve_restore_time(&self, _db: Db, as_of_micros: i64) -> Result<(u64, TerminalCut)> {
        self.events.lock().push(format!("restore-time:{as_of_micros}"));
        Ok((*self.epoch.lock(), TerminalCut { position: 7, time_micros: Some(as_of_micros) }))
    }

    async fn prepare_terminal_seal(&self, db: Db, expected_version: u64, evidence: &TerminalSealEvidenceRecord) -> Result<u64> {
        let stands = self.standing.lock().1;
        if !evidence.is_split() && evidence.cut_version != Version(stands) {
            return Err(Anomaly::head_moved(&rtdb_value::error::MovedHead {
                database: *db.0.as_bytes(), position: stands, time_micros: None, version: expected_version, held: None,
            }));
        }
        let Some((version, position)) = self.parks_at.lock().take() else { return Ok(expected_version) };
        let mut standing = self.standing.lock();
        (standing.0, standing.1) = (version, position);
        Ok(version)
    }

    async fn terminal_cut_seal(&self, _db: Db, _evidence: &TerminalSealEvidenceRecord) -> Result<Option<KeptSeal>> {
        Ok(self.cut_seal.lock().clone())
    }

    async fn recorded_restore(&self, _db: Db, _retry_digest: [u8; 32]) -> Result<Option<(Option<Db>, RestoreReceipt)>> {
        Ok(None)
    }

    async fn fork_id_spent(&self, _child: Db) -> Result<bool> { Ok(*self.fork_spent.lock()) }
    async fn is_fenced_unborn(&self, _: Db) -> Result<bool> { Ok(false) }

    async fn verify_discard_birth(&self, _child: Db, _target: &ForkDiscardTarget) -> Result<VerifiedDiscardBirth> {
        unreachable!("the trace only retires unborn forks")
    }

    async fn retire_unborn(&self, child: Db, _order: ForkDiscard, _expected_feed_key: &[u8]) -> Result<RetireOutcome> {
        self.retired.lock().push(child);
        self.events.lock().push(format!("retire-unborn:{child}"));
        Ok(RetireOutcome::Unborn(b"fence".to_vec()))
    }

    async fn await_quiet(&self, _db: Db) -> Result<()> {
        *self.quiet_waits.lock() += 1;
        self.events.lock().push("quiet".into());
        Ok(())
    }

    async fn prepared_move_version(&self, _db: Db, _from_pool: &Pool, _: &MoveAuthority) -> Result<u64> { Ok(6) }

    async fn head_for_attach(&self, db: Db) -> Result<Option<HeadView>> { self.head_view(db).await }

    async fn retire_moved_dues(&self, _guard: &MoveGuard<'_>) -> Result<()> { Ok(()) }

    async fn run_hygiene(&self, _db: Db) -> Result<()> {
        if *self.fail_next_hygiene.lock() {
            *self.fail_next_hygiene.lock() = false;
            self.events.lock().push("hygiene-failed".into());
            return Err(Anomaly::from_code(UNAVAILABLE, "injected hygiene failure"));
        }
        self.events.lock().push("hygiene".into());
        Ok(())
    }
    async fn signed_source(&self, _: Db) -> Result<Option<Option<Db>>> { Ok(None) }
    async fn signed_predecessor(&self, successor: Db) -> Result<Option<Db>> { Ok(self.signed_predecessors.lock().get(&successor).copied()) }
    async fn database_end(&self, _: Db) -> Result<Option<rtdb_cell_records::records::DatabaseEnd>> { Ok(None) }
    async fn forks_no_more(&self, _: Db, _: Db) -> Result<bool> { Ok(false) }
    async fn names_fork(&self, _: Db, _: Db) -> Result<bool> { Ok(false) }
    async fn is_unopened(&self, _: Db) -> Result<bool> { Ok(*self.unopened.lock()) }
    async fn birth_evidence(&self, _: Db) -> Result<Option<Vec<u8>>> { Ok(None) }
    async fn retire_abandoned_unborn(&self, _: Db) -> Result<crate::lifecycle::acts::AbandonedUnborn> { Ok(crate::lifecycle::acts::AbandonedUnborn::Occupied) }
    async fn arm_unbound_birth(&self, db: Db) -> Result<Option<rtdb_cell_due::due_queue::ArmedTimer>> {
        self.armed_births.lock().push(db);
        Ok(None)
    }
    async fn clear_unbound_birth(&self, _: &rtdb_cell_due::due_queue::ArmedTimer) -> Result<()> { Ok(()) }
    async fn birth_began(&self, _: Db) -> Result<bool> { Ok(true) }
    async fn arm_unborn_disposal(&self, _: Db) -> Result<()> { Ok(()) }
    async fn arm_lost_collection(&self, _: Db) -> Result<()> { Ok(()) }
    async fn loss_predecessor(&self, _: Db) -> Result<Option<Db>> { Ok(None) }
}

pub(in crate::lifecycle) fn test_birth_access(cell: &Cell, subject: &str) -> rtdb_database::attached::TenantAccess {
    let realm = rtdb_domain::names::CellName::try_from(cell.to_string()).unwrap();
    rtdb_database::attached::TenantAccess::restricted(
        rtdb_domain::tenant::TenantSelectors::for_local(realm, subject, rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None).unwrap(), Default::default(),
    )
}

/// The suspension that `owner` began.
fn lifts(writer_epoch: u64, retry_key: &[u8]) -> ResumeTarget {
    ResumeTarget { writer_epoch, retry_key: retry_key.to_vec(), by: SuspensionParty::caller("owner") }
}

#[tokio::test]
async fn a_caller_resumes_only_the_suspension_that_its_own_order_began() {
    let db = Db(Uuid::from_u128(2));
    let cut = TerminalCut { position: 10, time_micros: None };
    for (began_by, target, code) in [
        // The same principal in another role is another party.
        (SuspensionParty::operator("owner"), lifts(12, b"suspension"), Some(rtdb_value::error::SUSPENDED)),
        (SuspensionParty::operator("operator"), lifts(12, b"suspension"), Some(rtdb_value::error::SUSPENDED)),
        (SuspensionParty::caller("another caller"), lifts(12, b"suspension"), Some(rtdb_value::error::SUSPENDED)),
        (SuspensionParty::caller("owner"), lifts(12, b"another order"), Some(rtdb_value::error::SUSPENDED)),
        (SuspensionParty::caller("owner"), lifts(13, b"suspension"), Some(rtdb_value::error::SUSPENDED)),
        (SuspensionParty::operator("operator"), ResumeTarget { by: SuspensionParty::operator("operator"), ..lifts(12, b"another order") }, Some(rtdb_value::error::SUSPENDED)),
        (SuspensionParty::operator("operator"), ResumeTarget { by: SuspensionParty::operator("operator"), ..lifts(12, b"suspension") }, None),
        (SuspensionParty::caller("owner"), lifts(12, b"suspension"), None),
    ] {
        let (trace, acts, _, _) = harness((20, 10, Standing::default()));
        let id = SuspensionId {
            database_id: db.0, writer_epoch: 12, retry_key: b"suspension".to_vec(), began_by: began_by.clone(),
        };
        acts.suspend(db, id.clone()).await.unwrap();
        let suspended = trace.standing.lock().2.clone();
        let answer = acts.resume(db, &target, cut, test_resume_order(1)).await;
        match code {
            None => assert!(answer.is_ok(), "{began_by:?}: {target:?}"),
            Some(code) => {
                let refused = answer.unwrap_err();
                assert_eq!((refused.code.name, refused.context["writer-epoch"].as_u64()), (code, Some(12)), "{began_by:?}: {target:?}");
                assert_eq!(trace.standing.lock().2, suspended, "a refused resume leaves the suspension as it is");
            }
        }
    }
}

/// A freeze whose caller finds a legal hold is given back. A freeze for a rebuild, or one that a rebuild found, is not.
#[tokio::test]
async fn a_rebuild_that_finds_a_suspension_keeps_its_caller_from_resuming() {
    let db = Db(Uuid::from_u128(2));
    let cut = TerminalCut { position: 10, time_micros: None };
    let id = |retry_key: &[u8], began_by| SuspensionId { database_id: db.0, writer_epoch: 12, retry_key: retry_key.to_vec(), began_by };
    for (finds, resumes) in [
        (None, true),
        (Some(SuspensionParty::caller("another caller")), true),
        (Some(SuspensionParty::operator("operator")), true),
        (Some(SuspensionParty::Control { principal: "control.fence-rebuild".into() }), false),
    ] {
        let (trace, acts, _, _) = harness((20, 10, Standing::default()));
        acts.suspend(db, id(b"suspension", SuspensionParty::caller("owner"))).await.unwrap();
        if let Some(finds) = finds.clone() {
            let found = acts.suspend(db, id(b"another", finds)).await.unwrap_err();
            assert_eq!(found.code.name, rtdb_value::error::SUSPENDED);
        }
        let held = trace.standing.lock().2.clone();
        let answer = acts.resume(db, &lifts(12, b"suspension"), cut, test_resume_order(1)).await;
        assert_eq!(answer.is_ok(), resumes, "{finds:?}: {answer:?}");
        if !resumes {
            assert_eq!(answer.unwrap_err().code.name, rtdb_value::error::SUSPENDED);
            assert_eq!(trace.standing.lock().2, held);
            let operator = ResumeTarget { by: SuspensionParty::operator("operator"), ..lifts(12, b"suspension") };
            assert!(acts.resume(db, &operator, cut, test_resume_order(2)).await.is_ok(), "an operator still can");
        }
    }
}

#[tokio::test]
async fn a_resume_of_a_retired_epoch_is_gone_under_a_later_suspension() {
    let db = Db(Uuid::from_u128(2));
    let (trace, acts, records, _) = harness((20, 10, Standing::default()));
    // No desk keeps the receipt of the first resume here, so its key counts as expired.
    records.receipt_watermarks().create(&records.receipt_watermark_key(&Pool::new("p1")).unwrap(), &1).await.unwrap();
    let id = |writer_epoch, key: &[u8]| SuspensionId {
        database_id: db.0, writer_epoch, retry_key: key.to_vec(), began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner"),
    };
    let cut = TerminalCut { position: 10, time_micros: None };
    acts.suspend(db, id(12, b"first")).await.unwrap();
    acts.resume(db, &lifts(12, b"first"), cut, test_resume_order(1)).await.unwrap();
    let served = *trace.epoch.lock();
    // The order's own repeat keeps its receipt until the next suspension.
    assert!(acts.resume(db, &lifts(12, b"first"), cut, test_resume_order(1)).await.is_ok());
    acts.suspend(db, id(served, b"second")).await.unwrap();
    let stale = acts.resume(db, &lifts(12, b"first"), cut, test_resume_order(2)).await.unwrap_err();
    assert!(stale.is_gone(), "{stale}");
}

fn test_resume_order(number: u8) -> ResumeOrder {
    ResumeOrder {
        key: rtdb_cell_records::standing::ReceiptKey { issued_at_millis: 1, principal: "owner".into(), key: number.to_string() },
        fingerprint: [number; 32], retry_key: vec![number; 16],
    }
}

#[tokio::test]
async fn acts_executes_cover_seal_records_exact_hygiene_and_amendment_8_suspend_resume() {
    let trace = Arc::new(Trace {
        events: Mutex::new(Vec::new()),
        standing: Mutex::new((4, 10, Standing::default())),
        equivocate_next: Mutex::new(false),
        fail_next_seat: Mutex::new(false),
        fail_next_exact_report: Mutex::new(false),
        fail_next_hygiene: Mutex::new(false),
        ..Default::default()
    });
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let residency = Arc::new(Residency::new(8, 4));
    let acts = Arc::new(LifecycleActs::new(
        Cell::new("c1"),
        Pool::new("p1"),
        residency.clone(),
        records.clone(),
        trace.clone(),
        trace.clone(),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    ));
    let db = Db(Uuid::from_u128(1));
    let id = SuspensionId { database_id: db.0, writer_epoch: 4, retry_key: b"k".to_vec(), began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };

    // Suspend runs cover -> seal -> exact -> hygiene and releases any idle seat.
    let outcome = acts.suspend(db, id.clone()).await.unwrap();
    assert!(matches!(outcome, LifecycleOutcome::Suspended { .. }));
    assert!(residency.held_databases().is_empty(), "suspended database holds no idle seat");
    assert_eq!(*trace.events.lock(), vec!["cover:v5", "seal:v5", "exact:v5", "hygiene"]);

    // Resume with wrong expected_head refuses with head-moved carrying suspension identity.
    let err = acts
        .resume(db, &lifts(4, b"k"), TerminalCut { position: 99, time_micros: None }, test_resume_order(1))
        .await
        .unwrap_err();
    let moved = err.moved_head().expect("the refusal tells the head that stands");
    assert_eq!((moved.position, moved.version, moved.held.map(|held| held.retry_key)), (10, 5, Some(b"k".to_vec())));

    let resumed = acts
        .resume(db, &lifts(4, b"k"), TerminalCut { position: 10, time_micros: None }, test_resume_order(1))
        .await
        .unwrap();
    assert!(matches!(resumed, LifecycleOutcome::Resumed { identity, successor_epoch: 7, evidence } if identity == id && evidence.cut.head_position == 10));

    // Equivocation during a drop aborts before End and records quarantine in Standing + evidence.
    *trace.equivocate_next.lock() = true;
    let dropped_set = DueSet::from_iter([DuePurpose::Dispose { at_micros: 10 }]);
    let drop_plan = SealPlan::for_drop(
        &DueSet::empty(),
        dropped_set,
        SealOp::End { expected_version: 8, decision: TerminalDecision::Dropped { end_position: 10 } },
        9,
    );
    let res = acts.execute_seal_plan(db, drop_plan, Vec::new()).await.unwrap();
    assert!(matches!(res, SealOutcome::Equivocated(_)));
    assert!(trace.standing.lock().2.is_quarantined());
    let Standing::Live { quarantine: Some(mark), .. } = trace.standing.lock().2 else { panic!() };
    let ev_key = records.quarantine_evidence_key(&Cell::new("c1"), db, &mark.evidence_digest).unwrap();
    assert!(records.quarantine_evidence().read(&ev_key).await.unwrap().is_some());
}

#[tokio::test]
async fn resume_keeps_its_order_across_a_seat_failure_and_a_lost_completion() {
    let (trace, acts, _, _) = harness((20, 10, Standing::default()));
    let db = Db(Uuid::from_u128(2));
    let id = SuspensionId { database_id: db.0, writer_epoch: 12, retry_key: b"suspension".to_vec(), began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
    *trace.epoch.lock() = 20;
    acts.suspend(db, id.clone()).await.unwrap();
    let other = SuspensionId { retry_key: b"another caller".to_vec(), ..id.clone() };
    let refused = acts.suspend(db, other).await.unwrap_err();
    assert_eq!(refused.code.name, rtdb_value::error::SUSPENDED);
    let scope = refused.held_scope().expect("the refusal names the suspended scope");
    assert_eq!((scope.writer_epoch, scope.pool.as_str(), refused.suspension_fence()), (id.writer_epoch, "p1", Some((10, None))));
    trace.events.lock().clear();

    let cut = TerminalCut { position: 10, time_micros: None };
    let order = test_resume_order(1);
    *trace.fail_next_seat.lock() = true;
    let error = acts.resume(db, &lifts(12, b"suspension"), cut, order.clone()).await.unwrap_err();
    assert_eq!(error.category(), AnomalyCategory::Unavailable);
    assert!(matches!(
        trace.standing.lock().2,
        Standing::Live { service: Service::Resuming { retired_through: 20, .. }, quarantine: None, .. }
    ), "the resume retires the head's epoch, not only the older one that the suspension names");
    assert_eq!(*trace.events.lock(), vec!["seal:v22", "seat-failed:e23"]);

    *trace.fail_next_exact_report.lock() = true;
    assert!(acts.resume(db, &lifts(12, b"suspension"), cut, order.clone()).await.is_err());
    let replayed = acts.resume(db, &lifts(12, b"suspension"), cut, order.clone()).await.unwrap();
    assert!(matches!(&replayed, LifecycleOutcome::Resumed { identity, successor_epoch: 23, evidence } if identity == &id && evidence.cut.head_position == 10));
    let pool = Pool::new("p1");
    let rival = rtdb_cell_records::records::ReceiptRecord {
        request_fingerprint: [2; 32], planned: None, fork_expires_at: None, drop_plan: None, loss_plan: None, brought_by: None, ordered_again: false,
        outcome: None, issued_at_millis: order.key.issued_at_millis,
    };
    assert!(acts.records.begin_receipt(&pool, &order.key, &rival).await.unwrap().is_ok());
    acts.records.finish_receipt(&pool, &order.key, rival.request_fingerprint, replayed.clone()).await.unwrap();
    let result = acts.records.finish_receipt(&pool, &order.key, order.fingerprint, replayed.clone()).await.unwrap();
    let rtdb_store::register::UpdateOutcome::Unchanged(Some(held)) = result else { panic!("expected rival receipt") };
    assert_eq!(held.value.outcome.as_ref(), Some(&replayed));
    assert_eq!(suspension::confirms_resume(&held.value, &order, &replayed).unwrap_err().code, rtdb_log::errors::LOG_UNKNOWN);
    assert_eq!(trace.events.lock().iter().filter(|event| event.starts_with("seat:v")).count(), 1);
}

#[tokio::test]
async fn resume_reopens_the_keeper_seat_after_losing_its_installation_reply() {
    let (trace, acts, _, _) = harness((20, 10, Standing::default()));
    let db = Db(Uuid::from_u128(2));
    let id = SuspensionId { database_id: db.0, writer_epoch: 12, retry_key: b"suspension".to_vec(), began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
    acts.suspend(db, id.clone()).await.unwrap();
    trace.events.lock().clear();
    *trace.lose_seat_reply.lock() = true;

    let cut = TerminalCut { position: 10, time_micros: None };
    let order = test_resume_order(1);
    assert!(acts.resume(db, &lifts(12, b"suspension"), cut, order.clone()).await.is_err());
    let replayed = acts.resume(db, &lifts(12, b"suspension"), cut, order).await.unwrap();
    assert!(matches!(replayed, LifecycleOutcome::Resumed { identity, successor_epoch: 23, .. } if identity == id));
    assert_eq!(*trace.events.lock(), vec!["seal:v22", "seat:v23:e23", "seal:v24", "exact:v23", "hygiene"],
        "the resume reports at the epoch its writer reports at, not at the completion annex's later version");
}

/// The caller of a Resume is gone after its selection, or after its seat. The next wake ends the same Resume, and the order's
/// late repeat reads its outcome.
#[tokio::test]
async fn a_wake_finishes_the_resume_that_its_caller_left() {
    for seated in [false, true] {
        let (trace, acts, _, _) = harness((20, 10, Standing::default()));
        let db = Db(Uuid::from_u128(2));
        let id = SuspensionId { database_id: db.0, writer_epoch: 12, retry_key: b"suspension".to_vec(), began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
        acts.suspend(db, id.clone()).await.unwrap();
        *trace.lose_seat_reply.lock() = seated;
        *trace.fail_next_seat.lock() = !seated;
        let cut = TerminalCut { position: 10, time_micros: None };
        assert!(acts.resume(db, &lifts(12, b"suspension"), cut, test_resume_order(1)).await.is_err());
        assert!(trace.standing.lock().2.is_resuming());
        trace.events.lock().clear();

        let woken = acts.wake(db, super::WakeBasis::Ordinary, crate::seat::SeatKind::Serving).await.unwrap();
        assert_eq!(woken, rtdb_cell_membership::outcome::Outcome::Writing { db });
        let finished: &[&str] = if seated { &["seal:v24", "exact:v23"] } else { &["seat:v23:e23", "seal:v24", "exact:v23"] };
        assert_eq!(trace.events.lock()[..finished.len()], *finished);
        let Standing::Live { service: Service::Serving { resumed: Some(completed), .. }, .. } = trace.standing.lock().2.clone() else {
            panic!("the Resume is complete")
        };
        assert_eq!((completed.selected.order.clone(), completed.completion_version), (test_resume_order(1), 24));
        let late = acts.resume(db, &lifts(12, b"suspension"), cut, test_resume_order(1)).await.unwrap();
        assert!(matches!(late, LifecycleOutcome::Resumed { identity, successor_epoch: 23, .. } if identity == id));
    }
}

/// The key of a Resume that broke off has expired, so its caller orders again under a new key. The pending Resume is finished
/// and answers the new order, also when a wake finished it before. An order for another suspension, at another cut or of
/// another party gets no receipt, and no late order ends a later suspension.
#[tokio::test]
async fn a_resume_under_a_new_key_finishes_the_one_that_broke_off() {
    let db = Db(Uuid::from_u128(2));
    let cut = TerminalCut { position: 10, time_micros: None };
    let named = lifts(12, b"suspension");
    let later = |writer_epoch| SuspensionId {
        database_id: db.0, writer_epoch, retry_key: b"later".to_vec(), began_by: SuspensionParty::caller("owner"),
    };
    for (seated, woken) in [(false, false), (true, false), (false, true), (true, true)] {
        let (trace, acts, records, _) = harness((20, 10, Standing::default()));
        // No desk keeps the receipt of the first order here, so its key counts as expired.
        records.receipt_watermarks().create(&records.receipt_watermark_key(&Pool::new("p1")).unwrap(), &1).await.unwrap();
        acts.suspend(db, SuspensionId { retry_key: b"suspension".to_vec(), ..later(12) }).await.unwrap();
        *trace.lose_seat_reply.lock() = seated;
        *trace.fail_next_seat.lock() = !seated;
        assert!(acts.resume(db, &named, cut, test_resume_order(1)).await.is_err());
        assert!(trace.standing.lock().2.is_resuming());
        if woken { acts.wake(db, super::WakeBasis::Ordinary, crate::seat::SeatKind::Serving).await.unwrap(); }

        let answered = acts.resume(db, &named, cut, test_resume_order(2)).await.unwrap();
        let LifecycleOutcome::Resumed { identity, successor_epoch: 23, evidence } = answered else {
            panic!("the one Resume answers")
        };
        assert_eq!(evidence.cut.head_position, 10);
        assert_eq!((identity.retry_key, evidence.retry_key), (b"suspension".to_vec(), test_resume_order(2).retry_key));
        let resumed = trace.standing.lock().clone();
        assert!(matches!(&resumed.2, Standing::Live { service: Service::Serving { resumed: Some(done), .. }, .. }
            if done.selected.order == test_resume_order(1)));

        for (target, at) in [
            (lifts(12, b"another order"), cut),
            (lifts(13, b"suspension"), cut),
            (ResumeTarget { by: SuspensionParty::caller("another caller"), ..lifts(12, b"suspension") }, cut),
            (lifts(12, b"suspension"), TerminalCut { position: 11, time_micros: None }),
        ] {
            let refused = acts.resume(db, &target, at, test_resume_order(3)).await.unwrap_err();
            assert_eq!(refused.code, rtdb_cell_records::standing::errors::STANDING_STATE, "{target:?} at {at:?}");
        }
        assert_eq!(*trace.standing.lock(), resumed, "an answer changes nothing");

        *trace.place.lock() = None;
        acts.suspend(db, later(23)).await.unwrap();
        assert!(acts.resume(db, &named, cut, test_resume_order(4)).await.unwrap_err().is_gone());
        assert!(matches!(&trace.standing.lock().2, Standing::Live { service: Service::Suspended { identity, .. }, .. } if *identity == later(23)));
    }
}

/// A Suspend, a Restore and a Drop finish the Resume that broke off, and are then judged over the database that serves.
#[tokio::test]
async fn an_act_finishes_the_resume_that_broke_off_before_it_reads_the_head() {
    let db = Db(Uuid::from_u128(2));
    let cut = TerminalCut { position: 10, time_micros: None };
    let id = |writer_epoch, key: &[u8]| SuspensionId {
        database_id: db.0, writer_epoch, retry_key: key.to_vec(), began_by: SuspensionParty::caller("owner"),
    };
    for act in ["suspend", "restore", "drop"] {
        let (trace, acts, records, _) = harness((20, 10, Standing::default()));
        records.receipt_watermarks().create(&records.receipt_watermark_key(&Pool::new("p1")).unwrap(), &1).await.unwrap();
        acts.suspend(db, id(12, b"suspension")).await.unwrap();
        *trace.fail_next_seat.lock() = true;
        assert!(acts.resume(db, &lifts(12, b"suspension"), cut, test_resume_order(1)).await.is_err());
        trace.events.lock().clear();
        match act {
            "suspend" => { acts.suspend(db, id(23, b"later")).await.unwrap(); }
            "drop" => {
                let order = rtdb_cell_records::records::DropRecord {
                    admitted_at_micros: None, unreadable_by_micros: 77, counters: Default::default(), origin: rtdb_cell_records::records::DropOrigin::default(),
                    holds: rtdb_cell_records::records::DropHolds::Unbound,
                };
                records.create_named(acts.cell(), db, &NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
                records.bind_name(acts.cell(), &Pool::new("p1"), "orders", db, RouteClaim::Claim).await.unwrap();
                acts.drop_database(db, &name("orders"), order, DropScope::Ordinary, None).await.unwrap();
            }
            // The restore itself needs a birth record, which this database has none of.
            _ => { let _ = acts.restore(db, restore_to(db, 5, 9)).await; }
        }
        assert_eq!(trace.events.lock()[..3], ["seat:v23:e23", "seal:v24", "exact:v23"], "{act}");
        assert!(!trace.standing.lock().2.is_resuming(), "{act}");
    }
}

/// An entry of the erase ledger is lost between the selection of a Resume and its seat. No writer opens, and every act but a
/// Suspend and a Drop is refused and leaves the Resume. A Drop ends the database. A Suspend under another key takes the
/// suspension over, so a late copy of the withdrawn Resume lifts nothing, and a new order that names the later one does.
#[tokio::test]
async fn a_resume_that_no_writer_can_finish_is_withdrawn_by_a_suspend_and_a_drop() {
    let db = Db(Uuid::from_u128(2));
    let cut = TerminalCut { position: 10, time_micros: None };
    let id = |writer_epoch, key: &[u8]| SuspensionId {
        database_id: db.0, writer_epoch, retry_key: key.to_vec(), began_by: SuspensionParty::caller("owner"),
    };
    let stuck = async || {
        let (trace, acts, records, _) = harness((20, 10, Standing::default()));
        *trace.epoch.lock() = 20;
        records.create_named(acts.cell(), db, &NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
        records.bind_name(acts.cell(), &Pool::new("p1"), "orders", db, RouteClaim::Claim).await.unwrap();
        acts.suspend(db, id(12, b"suspension")).await.unwrap();
        *trace.lost_erase_entry.lock() = true;
        acts.resume(db, &lifts(12, b"suspension"), cut, test_resume_order(1)).await.unwrap_err();
        let woken = acts.wake(db, super::WakeBasis::Ordinary, crate::seat::SeatKind::Serving).await.unwrap_err();
        assert_eq!(woken.code, rtdb_erase_ledger::errors::ERASE_LEDGER);
        acts.restore(db, restore_to(db, 5, 9)).await.unwrap_err();
        assert!(trace.standing.lock().2.is_resuming(), "a caller that wants the database to run withdraws nothing");
        (trace, acts)
    };

    let (trace, acts) = stuck().await;
    let repeated = acts.suspend(db, id(12, b"suspension")).await.unwrap_err();
    assert_eq!(repeated.code, rtdb_erase_ledger::errors::ERASE_LEDGER);
    assert!(trace.standing.lock().2.is_resuming(), "a late copy of the first Suspend is older than the Resume");
    let later = id(20, b"later");
    let stands = || matches!(&trace.standing.lock().2, Standing::Live {
        service: Service::Suspended { identity, retired_through: 20, .. }, quarantine: None, ..
    } if *identity == later);
    for _ in 0..2 {
        let suspended = acts.suspend(db, later.clone()).await.unwrap();
        assert!(matches!(suspended, LifecycleOutcome::Suspended { identity, .. } if identity == later));
        assert!(stands());
    }
    *trace.lost_erase_entry.lock() = false;
    for order in [1, 2] {
        let late = acts.resume(db, &lifts(12, b"suspension"), cut, test_resume_order(order)).await.unwrap_err();
        assert!(late.is_gone(), "{late}");
        assert!(stands(), "a Resume of the suspension before it lifts nothing");
    }
    let resumed = acts.resume(db, &lifts(20, b"later"), cut, test_resume_order(3)).await.unwrap();
    assert!(matches!(resumed, LifecycleOutcome::Resumed { identity, .. } if identity == later));

    let (trace, acts) = stuck().await;
    let record = rtdb_cell_records::records::DropRecord {
        admitted_at_micros: None, unreadable_by_micros: 77, counters: Default::default(), origin: rtdb_cell_records::records::DropOrigin::default(),
        holds: rtdb_cell_records::records::DropHolds::Unbound,
    };
    let dropped = acts.drop_database(db, &name("orders"), record, DropScope::Ordinary, None).await.unwrap();
    assert!(matches!(dropped, LifecycleOutcome::Dropped { database, end_position: 10, .. } if database == db));
    assert!(trace.standing.lock().2.is_ended());
    *trace.lost_erase_entry.lock() = false;
    let repeated = acts.resume(db, &lifts(12, b"suspension"), cut, test_resume_order(1)).await.unwrap_err();
    assert!(repeated.is_gone(), "the withdrawn order is never told that it resumed the database: {repeated}");
}

/// The caller of a Resume leaves while the seat is written. The Resume ends without it, and a drain waits for that end.
#[tokio::test]
async fn a_resume_ends_without_its_caller() {
    let (trace, acts, _, _) = harness((20, 10, Standing::default()));
    let db = Db(Uuid::from_u128(2));
    let id = SuspensionId { database_id: db.0, writer_epoch: 12, retry_key: b"suspension".to_vec(), began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
    acts.suspend(db, id).await.unwrap();
    let gate = Arc::new(TerminalCasGate::default());
    *trace.seat_gate.lock() = Some(Arc::clone(&gate));
    let resume = LifecycleAct::Resume {
        db, suspension: lifts(12, b"suspension"), expected_cut: TerminalCut { position: 10, time_micros: None }, order: test_resume_order(1),
    };
    {
        let asked = acts.act(resume.clone());
        tokio::pin!(asked);
        tokio::select! {
            biased;
            answer = &mut asked => panic!("the seat is held: {answer:?}"),
            () = gate.reached.notified() => {}
        }
    }
    assert!(trace.standing.lock().2.is_resuming());
    gate.proceed.notify_one();
    acts.started().finish().await;
    assert!(matches!(
        trace.standing.lock().2, Standing::Live { service: Service::Serving { resumed: Some(_), .. }, .. }
    ));
    let refused = acts.act(resume).await.unwrap_err();
    assert_eq!(refused.code, crate::lifecycle::dispatch_unavailable().code, "a draining node starts no Resume");
}

/// The caller asks, and leaves while the seat is written. What it asked for then runs to its end.
async fn leaves_at_the_seat<T: std::fmt::Debug>(trace: &Trace, acts: &LifecycleActs, asked: impl Future<Output = T>) {
    let gate = Arc::new(TerminalCasGate::default());
    *trace.seat_gate.lock() = Some(Arc::clone(&gate));
    {
        tokio::pin!(asked);
        tokio::select! {
            biased;
            answer = &mut asked => panic!("the seat is held: {answer:?}"),
            () = gate.reached.notified() => {}
        }
    }
    gate.proceed.notify_one();
    acts.started().finish().await;
}

fn owners_suspension(db: Db) -> SuspensionId {
    SuspensionId { database_id: db.0, writer_epoch: 4, retry_key: b"suspension".to_vec(), began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") }
}

#[tokio::test]
async fn restore_points_park_the_writer_that_they_seated_without_their_caller() {
    use rtdb_cell_membership::dispatch::DispatchBudget;

    let (trace, acts, _, _) = harness((4, 10, Standing::default()));
    let db = Db(Uuid::from_u128(93));
    let right = DispatchBudget::standard(&rtdb_effects::system::monotonic());
    let read = crate::lifecycle::desk::LifecycleRead::RestorePoints { db };
    leaves_at_the_seat(&trace, &acts, acts.read_for_caller(read.clone(), &right)).await;
    let events = trace.events.lock().clone();
    let at = |wanted: &str| events.iter().position(|event| event.starts_with(wanted)).unwrap_or_else(|| panic!("no {wanted} in {events:?}"));
    assert!(at("seat:") < at("points") && at("points") < at("seal:"), "{events:?}");

    let refused = acts.read_for_caller(read, &right).await.unwrap_err();
    assert_eq!(refused.code, crate::lifecycle::dispatch_unavailable().code, "a draining node seats nothing");
    assert_eq!(*trace.events.lock(), events);
}

#[tokio::test]
async fn a_suspension_of_an_unopened_database_ends_without_its_caller() {
    let (trace, acts, _, _) = harness((4, 9, Standing::default()));
    *trace.unopened.lock() = true;
    let db = Db(Uuid::from_u128(94));
    let suspend = LifecycleAct::Suspend { db, identity: owners_suspension(db) };
    leaves_at_the_seat(&trace, &acts, acts.act(suspend.clone())).await;
    assert!(matches!(
        trace.standing.lock().2, Standing::Live { service: Service::Suspended { ref identity, .. }, .. } if *identity == owners_suspension(db)
    ));

    let refused = acts.act(suspend).await.unwrap_err();
    assert_eq!(refused.code, crate::lifecycle::dispatch_unavailable().code, "a draining node says neither done nor gone");
    assert!(!refused.is_gone());
}

/// Whoever orders the end of a database that no writer opened leaves at each await in turn. The database then stands as it
/// did, or the order is carried out, and the writer that signed the birth is parked in both cases.
#[tokio::test]
async fn an_order_dropped_at_any_await_is_carried_out_or_never_began() {
    let db = Db(Uuid::from_u128(96));
    let sealed = TerminalSealEvidenceRecord { cut_version: Version(10), ..terminal_evidence(db) };
    for suspends in [true, false] {
        let awaits = rtdb_effects::cancel::at_every_await(
            async || {
                // A terminal seal of an unopened database is refused after its birth is signed, so this one is open.
                let (trace, acts, _, _) = harness((4, 10, Standing::default()));
                *trace.unopened.lock() = suspends;
                (trace, acts)
            },
            async |(_, acts)| match suspends {
                true => acts.act(LifecycleAct::Suspend { db, identity: owners_suspension(db) }).await.map(drop),
                false => acts.seal_terminal_for_caller(TerminalSeal { db, evidence: sealed.clone() }, None).await.map(drop),
            },
            async |(trace, acts), cut| {
                acts.started().finish().await;
                let events = trace.events.lock().clone();
                let (version, _, standing) = trace.standing.lock().clone();
                let done = match &standing {
                    Standing::Ended(_) => true,
                    Standing::Live { service, .. } => matches!(service, Service::Suspended { .. }),
                };
                assert!(done || version == 4, "the head moved and the order is not carried out: {standing:?} {events:?}");
                if let Some(answer) = cut.ended() {
                    answer.unwrap();
                    assert!(done);
                }
                if let Some(seated) = events.iter().rposition(|event| event.starts_with("seat:")) {
                    assert!(events[seated..].iter().any(|event| event.starts_with("seal:")), "{events:?}");
                }
            },
        ).await;
        assert!(awaits >= 1);
    }
}

/// The turn comes free after the certificate of the caller has ended.
#[tokio::test]
async fn an_act_takes_no_turn_after_the_right_of_its_caller_has_ended() {
    use rtdb_cell_membership::dispatch::DispatchBudget;

    let (trace, acts, _, residency) = harness((4, 10, Standing::default()));
    let db = Db(Uuid::from_u128(95));
    let tenancy = residency.tenancy(db);
    let turn = tenancy.lock_turn().await;
    let right = DispatchBudget::within(&rtdb_effects::system::monotonic(), Duration::from_millis(20));
    let refused = acts.act_within(LifecycleAct::Suspend { db, identity: owners_suspension(db) }, Some(&right)).await.unwrap_err();
    assert_eq!(refused.code, crate::lifecycle::dispatch_unavailable().code);
    assert!(!refused.prior_use_unknown(), "it never had the turn, so it did nothing and can be asked again");
    drop(turn);
    acts.started().finish().await;
    assert!(trace.events.lock().is_empty(), "nothing was sealed or seated");
    assert_eq!(trace.standing.lock().0, 4);
}

#[tokio::test]
async fn resume_refuses_a_seat_other_than_its_selected_epoch() {
    let db = Db(Uuid::from_u128(1));
    let (trace, acts, _, _) = harness((10, 10, Standing::default()));
    let identity = SuspensionId { database_id: db.0, writer_epoch: 4, retry_key: b"suspend".to_vec(), began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
    acts.suspend(db, identity).await.unwrap();
    *trace.seat_epoch_override.lock() = Some(19);
    let refused = acts.resume(
        db, &lifts(4, b"suspend"), TerminalCut { position: 10, time_micros: None }, test_resume_order(1),
    ).await.unwrap_err();
    assert_eq!(refused.code, rtdb_log::errors::LOG_UNKNOWN);
    assert!(matches!(trace.standing.lock().2, Standing::Live { service: Service::Resuming { .. }, .. }));
}

#[tokio::test]
async fn suspend_releases_tenancy_once_park_lands_even_if_exact_report_or_hygiene_fails() {
    let trace = Arc::new(Trace {
        events: Mutex::new(Vec::new()),
        standing: Mutex::new((4, 10, Standing::default())),
        equivocate_next: Mutex::new(false),
        fail_next_seat: Mutex::new(false),
        fail_next_exact_report: Mutex::new(true),
        fail_next_hygiene: Mutex::new(false),
        ..Default::default()
    });
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let residency = Arc::new(Residency::new(8, 4));
    let acts = Arc::new(LifecycleActs::new(
        Cell::new("c1"),
        Pool::new("p1"),
        residency.clone(),
        records,
        trace.clone(),
        trace.clone(),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    ));
    let db = Db(Uuid::from_u128(3));
    let tenancy = residency.tenancy(db);
    tenancy.swap_state(TenancyState::Parking { seat_version: 4 });
    assert_eq!(residency.held_databases(), vec![db]);

    let id = SuspensionId { database_id: db.0, writer_epoch: 4, retry_key: b"park-report-fail".to_vec(), began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
    let err = acts.suspend(db, id).await.unwrap_err();
    assert_eq!(err.category(), AnomalyCategory::Unavailable);
    assert!(matches!(tenancy.state(), TenancyState::Released), "tenancy must be released once park seal lands");
    assert!(residency.held_databases().is_empty(), "suspended database must not remain held");
    drop(tenancy);
    assert!(residency.get(db).is_none(), "released tenancy must be pruned from Residency");
    assert!(matches!(
        trace.standing.lock().2,
        Standing::Live { service: Service::Suspended { .. }, quarantine: None, .. }
    ));
    assert_eq!(*trace.events.lock(), vec!["cover:v5", "seal:v5", "exact-failed:v5"]);

    // Same obligation when exact report succeeds and hygiene fails after park.
    let db2 = Db(Uuid::from_u128(4));
    *trace.standing.lock() = (4, 10, Standing::default());
    *trace.fail_next_hygiene.lock() = true;
    trace.events.lock().clear();
    let tenancy2 = residency.tenancy(db2);
    tenancy2.swap_state(TenancyState::Parking { seat_version: 4 });

    let id2 = SuspensionId { database_id: db2.0, writer_epoch: 4, retry_key: b"park-hygiene-fail".to_vec(), began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
    let err2 = acts.suspend(db2, id2).await.unwrap_err();
    assert_eq!(err2.category(), AnomalyCategory::Unavailable);
    assert!(matches!(tenancy2.state(), TenancyState::Released), "tenancy must be released even if hygiene fails after park");
    assert!(residency.held_databases().is_empty());
    drop(tenancy2);
    assert!(residency.get(db2).is_none());
    assert_eq!(*trace.events.lock(), vec!["cover:v5", "seal:v5", "exact:v5", "hygiene-failed"]);
}

fn harness(standing: (u64, u64, Standing)) -> (Arc<Trace>, Arc<LifecycleActs>, ControlRecords, Arc<Residency>) {
    let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
    let (trace, acts, residency) = harness_for_pool(Pool::new("p1"), &records, standing);
    (trace, acts, records, residency)
}

fn harness_for_pool(
    pool: Pool, records: &ControlRecords, standing: (u64, u64, Standing),
) -> (Arc<Trace>, Arc<LifecycleActs>, Arc<Residency>) {
    let trace = Arc::new(Trace { standing: Mutex::new(standing), epoch: Mutex::new(3), ..Default::default() });
    let residency = Arc::new(Residency::new(8, 4));
    let acts = Arc::new(LifecycleActs::new(
        Cell::new("c1"),
        pool,
        residency.clone(),
        records.clone(),
        trace.clone(),
        trace.clone(),
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    ));
    (trace, acts, residency)
}

/// An operator's order to restore `db`, a database of no installation, to `position`. The operator saw the commit at 10.
fn restore_to(db: Db, position: u64, retry: u8) -> super::RestoreOrder {
    super::RestoreOrder {
        target: TerminalCut { position, time_micros: None },
        statement: RestoreStatement { restored: db, basis: rtdb_cell_records::records::RestoreBasis::Standalone { last_commit: 10 } },
        sender: SuspensionParty::operator("operator"),
        keep_as: None, window: None, retry_digest: [retry; 32], custody_edep: None,
    }
}

fn restore_act(db: Db, position: u64, retry: u8, keep_as: Option<(rtdb_cell_records::name::DatabaseName, Db)>) -> LifecycleAct {
    let super::RestoreOrder { target, statement, sender, window, retry_digest, custody_edep, .. } = restore_to(db, position, retry);
    LifecycleAct::Restore { custody_edep, db, target, statement, sender, keep_as, window, retry_digest }
}

fn name(text: &str) -> rtdb_cell_records::name::DatabaseName { rtdb_cell_records::name::DatabaseName::parse(text).unwrap() }

pub(in crate::lifecycle) async fn founder_control() -> rtdb_identity::NodeIdentity {
    use rtdb_identity::{NodeIdentity, NodeSubject, PoolAddress, UrnSubjectCodec, local::LocalAuthority};
    let wall = rtdb_effects::manual::FixedWall::at_micros(2_000_000_000_000_000);
    let ca = LocalAuthority::new(wall.clone(), Duration::from_secs(60), UrnSubjectCodec::logkeeper()).unwrap();
    let subject = NodeSubject::member(rtdb_domain::names::NodeId::new(Uuid::from_u128(1)).unwrap(), PoolAddress::control("c1").unwrap());
    NodeIdentity::obtain(&ca.caller(subject), ca.trust(), wall.now().to_system_time().unwrap()).await.unwrap()
}

#[tokio::test]
async fn a_hosted_create_with_no_committed_founder_cannot_birth_a_database() {
    let (trace, acts, records, _) = harness((0, 0, Standing::default()));
    let db = Db(Uuid::from_u128(20));
    for claim in [IdClaim::First, IdClaim::Again, IdClaim::Genesis] {
        let error = acts.act(LifecycleAct::Create {
            statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
            name: name("orders"), db, window: Duration::from_secs(60), custody: rtdb_history::disposal::Custody::Standalone, class: DatabaseClass::Data,
            census: CensusRegister::ungrouped(), custody_edep: None, access: test_birth_access(&acts.cell, "alice"), claim,
        }).await.unwrap_err();
        assert!(error.is(&rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::FounderUndeclared)));
        assert_eq!(error.effect(), rtdb_value::error::OutcomeEffect::NotApplied);
    }
    assert!(trace.events.lock().is_empty());
    assert!(records.named(&acts.cell, db).await.unwrap().is_none());
}

#[tokio::test]
async fn an_attempt_past_its_bound_writes_neither_a_birth_nor_its_record() {
    let (trace, acts, records, _) = harness((0, 0, Standing::default()));
    let db = Db(Uuid::from_u128(21));
    records.create_founder_authority(&acts.cell, db, &acts.pool, rtdb_tx::founder_authority::StaleWorkBound::Undeclared, &founder_control().await).await.unwrap();
    let create = || LifecycleAct::Create {
        statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
        name: name("orders"), db, window: Duration::from_secs(60), custody: rtdb_history::disposal::Custody::Standalone, class: DatabaseClass::Data,
        census: CensusRegister::ungrouped(), custody_edep: None, access: test_birth_access(&acts.cell, "alice"), claim: IdClaim::First,
    };
    *trace.outlived.lock() = true;
    assert_eq!(acts.act(create()).await.unwrap_err().code, rtdb_cell_records::errors::ACT_OUTCOME);
    assert!(trace.births.lock().is_empty());
    assert!(records.named(&acts.cell, db).await.unwrap().is_none());
    *trace.outlived.lock() = false;
    acts.act(create()).await.unwrap();
    assert!(records.named(&acts.cell, db).await.unwrap().is_some());
}

#[tokio::test]
async fn create_births_cold_binds_the_name_and_reports_exact_before_answering_and_replays_on_retry() {
    let (trace, acts, records, residency) = harness((0, 0, Standing::default()));
    let db = Db(Uuid::from_u128(21));
    let window = Duration::from_secs(3600);
    let control = founder_control().await;
    for founder in [db, Db(Uuid::from_u128(23))] {
        records.create_founder_authority(&acts.cell, founder, &acts.pool, rtdb_tx::founder_authority::StaleWorkBound::Undeclared, &control).await.unwrap();
    }

    let created = acts.act(LifecycleAct::Create { statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(), access: test_birth_access(&acts.cell, "alice"), custody_edep: None, name: name("orders"), db, window, custody: rtdb_history::disposal::Custody::Standalone, class: DatabaseClass::Data, census: CensusRegister::ungrouped(), claim: IdClaim::First }).await.unwrap();
    assert_eq!(
        created,
        LifecycleOutcome::Created { database: db, writer_epoch: 1, pool: Pool::new("p1"), birth_bytes: db.0.as_bytes().to_vec() }
    );
    assert_eq!(*trace.events.lock(), vec![format!("birth:{db}"), "exact:v1".into(), "hygiene".into()]);
    let binding = records.binding(&Cell::new("c1"), db).await.unwrap().unwrap();
    assert_eq!(binding.birth.name.as_deref(), Some("orders"));
    assert!(binding.access.admits(Some(rtdb_domain::tenant::TenantMember::Local { subject: "alice", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) })));
    assert!(!binding.access.admits(Some(rtdb_domain::tenant::TenantMember::Local { subject: "bob", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) })));
    assert_eq!(records.name(&Pool::new("p1"), "orders").await.unwrap().unwrap().value.serving(), Some(db));
    let route = records.read_named_route(&Cell::new("c1"), "orders").await.unwrap().unwrap().value;
    assert_eq!((route.pool, route.database), (Pool::new("p1"), db), "a birth claims the name's route");
    assert!(residency.get(db).is_none(), "a birth leaves no tenancy behind");

    trace.events.lock().clear();
    let replayed = acts.act(LifecycleAct::Create { statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(), access: test_birth_access(&acts.cell, "alice"), custody_edep: None, name: name("orders"), db, window, custody: rtdb_history::disposal::Custody::Standalone, class: DatabaseClass::Data, census: CensusRegister::ungrouped(), claim: IdClaim::First }).await.unwrap();
    assert_eq!(replayed, created);
    assert_eq!(*trace.events.lock(), vec![format!("birth-replayed:{db}"), "exact:v1".into(), "hygiene".into()]);

    trace.armed_births.lock().clear();
    trace.events.lock().clear();
    let another_creator = acts.act(LifecycleAct::Create {
        statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
        access: test_birth_access(&acts.cell, "bob"),
        custody_edep: None, name: name("orders"), db, window, custody: rtdb_history::disposal::Custody::Standalone, class: DatabaseClass::Data,
        census: CensusRegister::ungrouped(), claim: IdClaim::Again,
    }).await.unwrap_err();
    assert_eq!(another_creator.code, rtdb_cell_records::errors::CLAIMED_ID_BOUND);
    assert!(trace.armed_births.lock().is_empty() && trace.events.lock().is_empty(), "refused before the timer and the root");
    assert_eq!(records.binding(&Cell::new("c1"), db).await.unwrap().unwrap().access, binding.access);

    let other = acts.act(LifecycleAct::Create { statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(), access: test_birth_access(&acts.cell, "alice"), custody_edep: None, name: name("billing"), db, window, custody: rtdb_history::disposal::Custody::Standalone, class: DatabaseClass::Data, census: CensusRegister::ungrouped(), claim: IdClaim::First }).await.unwrap_err();
    assert_eq!(other.code, rtdb_cell_records::errors::CLAIMED_ID_TAKEN);

    let taken = acts
        .act(LifecycleAct::Create { statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(), access: test_birth_access(&acts.cell, "alice"), custody_edep: None, name: name("orders"), db: Db(Uuid::from_u128(23)), window, custody: rtdb_history::disposal::Custody::Standalone, class: DatabaseClass::Data, census: CensusRegister::ungrouped(), claim: IdClaim::First })
        .await
        .unwrap_err();
    assert_eq!(taken.code.name, "rtdb/name-taken", "a name another database holds is never rebound by a birth");
    assert_eq!(records.name(&Pool::new("p1"), "orders").await.unwrap().unwrap().value.serving(), Some(db));
}

#[tokio::test]
async fn a_first_claim_is_born_only_where_nothing_used_the_id_and_a_retry_finishes_its_attempt() {
    let (_, acts, records, _) = harness((0, 0, Standing::default()));
    let db = Db(Uuid::from_u128(24));
    let window = Duration::from_secs(60);
    let create = |claim| LifecycleAct::Create {
        statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
        access: test_birth_access(&acts.cell, "alice"),
        custody_edep: None,
        name: name("orders"),
        db,
        window,
        custody: rtdb_history::disposal::Custody::Standalone, class: DatabaseClass::Data,
        census: CensusRegister::ungrouped(),
        claim,
    };
    let control = founder_control().await;
    records.create_founder_authority(&acts.cell, db, &acts.pool, rtdb_tx::founder_authority::StaleWorkBound::Undeclared, &control).await.unwrap();
    let founder = records.open_founder_birth(&acts.cell, db, &acts.pool).await.unwrap();
    let salt = founder.birth_seed().unwrap().salt();
    acts.heads.birth(db, BirthPlan::Created { founder, custody_edep: None, window, class: DatabaseClass::Data, census: CensusRegister::ungrouped() },
        rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(test_birth_access(&acts.cell, "alice").audience(), salt), BirthAdmission::Fresh).await.unwrap();

    let refused = acts.act(create(IdClaim::First)).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_records::errors::CLAIMED_ID_TAKEN);
    assert!(records.name(&Pool::new("p1"), "orders").await.unwrap().is_none(), "a refused claim binds nothing");

    acts.act(create(IdClaim::Again)).await.unwrap();
    assert_eq!(records.name(&Pool::new("p1"), "orders").await.unwrap().unwrap().value.serving(), Some(db));
    acts.act(create(IdClaim::First)).await.unwrap();
}

#[tokio::test]
async fn a_ledger_is_born_with_its_class_and_refuses_fork_restore_and_declared_loss_before_any_effect() {
    let (trace, acts, records, _) = harness((4, 10, Standing::default()));
    let ledger = Db(Uuid::from_u128(25));
    let window = Duration::from_secs(60);
    let control = founder_control().await;
    records.create_founder_authority(&acts.cell, ledger, &acts.pool, rtdb_tx::founder_authority::StaleWorkBound::Undeclared, &control).await.unwrap();
    acts.act(LifecycleAct::Create { statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(), access: test_birth_access(&acts.cell, "alice"), custody_edep: None, name: name("journal"), db: ledger, window, custody: rtdb_history::disposal::Custody::Standalone, class: DatabaseClass::Ledger, census: CensusRegister::ungrouped(), claim: IdClaim::First }).await.unwrap();
    assert_eq!(records.class(&Cell::new("c1"), ledger).await.unwrap(), DatabaseClass::Ledger);
    trace.armed_births.lock().clear();
    trace.events.lock().clear();
    let reclassed = acts
        .act(LifecycleAct::Create { statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(), access: test_birth_access(&acts.cell, "alice"), custody_edep: None, name: name("journal"), db: ledger, window, custody: rtdb_history::disposal::Custody::Standalone, class: DatabaseClass::Data, census: CensusRegister::ungrouped(), claim: IdClaim::First })
        .await
        .unwrap_err();
    assert_eq!(reclassed.code, rtdb_cell_records::errors::CLAIMED_ID_BOUND);
    assert!(trace.armed_births.lock().is_empty() && trace.events.lock().is_empty(), "refused before the timer and the root");
    trace.events.lock().clear();

    let fork = acts
        .act(LifecycleAct::Fork {
            custody_edep: None,
            child: name("journal-copy"),
            db: Db(Uuid::from_u128(26)),
            parent: ledger,
            cut_position: 10,
            filter: None,
            window: Some(window),
        })
        .await
        .unwrap_err();
    let restore = acts
        .act(restore_act(ledger, 4, 0, None))
        .await
        .unwrap_err();
    let kept = acts
        .act(restore_act(ledger, 4, 0, Some((name("journal-before"), Db(Uuid::from_u128(27))))))
        .await
        .unwrap_err();
    let lost = acts
        .act(LifecycleAct::DeclareLost {
            custody_edep: None,
            name: name("journal"),
            db: ledger,
            successor: (name("journal"), Db(Uuid::from_u128(28))),
            expected_version: 4,
            window,
            stated: stated(),
            evidence: crate::decide::LossEvidence {
                keepers: vec![1, 2],
                replaced: Vec::new(),
                terminated: vec!["i-1".into(), "i-2".into()],
                statement: "terminated by the operator".into(),
                confirmed: true,
            },
        })
        .await
        .unwrap_err();
    for refused in [fork, restore, kept, lost] {
        assert_eq!(refused.code, rtdb_cell_records::errors::LEDGER_CLASS);
    }
    assert!(trace.events.lock().is_empty(), "a refused rebuild seals, births and reports nothing");
    assert_eq!(*trace.quiet_waits.lock(), 0);
}

#[tokio::test]
async fn an_operator_cannot_restore_a_managed_database_or_its_fork_under_a_different_name() {
    use rtdb_history::disposal::Custody;
    let (trace, acts, records, _) = harness((4, 10, Standing::default()));
    let parent = Db(Uuid::from_u128(30));
    let child = Db(Uuid::from_u128(31));
    let managed = NamedRecord {
        custody: Custody::Managed,
        ..NamedRecord::new("source", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    };
    records.create_named(acts.cell(), parent, &managed).await.unwrap();
    let denied = acts.act(restore_act(parent, 6, 1, Some((name("copy"), child)))).await.unwrap_err();
    assert_eq!(denied.code, rtdb_cell_records::errors::RESTORE_STATEMENT);
    assert!(trace.births.lock().is_empty());
    acts.act(LifecycleAct::Fork {
        custody_edep: None, child: name("unrelated"), db: child, parent, cut_position: 6, filter: None, window: None,
    }).await.unwrap();
    assert_eq!(records.custody(acts.cell(), child).await.unwrap(), Custody::Managed);
    let denied = acts.act(restore_act(child, 6, 2, None)).await.unwrap_err();
    assert_eq!(denied.code, rtdb_cell_records::errors::RESTORE_STATEMENT);
}

#[tokio::test]
async fn fork_records_its_parent_cut_and_a_restore_with_keep_as_forks_before_it_restores() {
    let (trace, acts, records, _) = harness((4, 10, Standing::default()));
    let parent = Db(Uuid::from_u128(30));
    let kept = Db(Uuid::from_u128(31));
    let fork = LifecycleAct::Fork {
        custody_edep: None, child: name("orders-before"), db: kept, parent, cut_position: 6, filter: None, window: None,
    };
    for unrecorded in [fork, restore_act(parent, 6, 1, Some((name("orders-before"), kept)))] {
        assert_eq!(acts.act(unrecorded).await.unwrap_err().code, rtdb_cell_records::errors::CLASS_UNRECORDED);
    }
    assert!(trace.events.lock().is_empty(), "a database of unknown class is never rebuilt");
    records.create_named(acts.cell(), parent, &rtdb_cell_records::records::NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();

    let restored = acts
        .act(restore_act(parent, 6, 1, Some((name("orders-before"), kept))))
        .await
        .unwrap();
    assert_eq!(
        restored,
        LifecycleOutcome::Restored { database: parent, writer_epoch: 3, kept: Some(kept), marker_position: 6, receipt: None }
    );
    let events = trace.events.lock().clone();
    assert_eq!(
        events,
        vec![format!("birth:{kept}"), "exact:v1".into(), "hygiene".into(), "cover:v5".into(), "restore:v5:@6".into(), "exact:v5".into(), "hygiene".into()]
    );
    let bound = records.binding(&Cell::new("c1"), kept).await.unwrap().unwrap();
    assert_eq!(bound.birth.fork_source.map(|source| (source.parent, source.cut.position)), Some((parent, 10)));
    assert_eq!(records.name(&Pool::new("p1"), "orders-before").await.unwrap().unwrap().value.serving(), Some(kept));
    assert!(matches!(trace.births.lock()[0].1.0, BirthPlan::Forked { parent: p, cut_position: 10, .. } if p.db() == parent));

    let past = acts
        .act(restore_act(parent, 99, 2, None))
        .await
        .unwrap_err();
    assert_eq!(past.code.name, "rtdb.multi/restore-target");
}

#[tokio::test]
async fn restore_due_report_is_sealed_at_the_confirmed_marker_lsn() {
    let (trace, acts, records, _) = harness((4, 10, Standing::default()));
    let db = Db(Uuid::from_u128(31));
    records.create_named(acts.cell(), db, &rtdb_cell_records::records::NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    *trace.restore_marker_lsn.lock() = Some(11);

    acts.restore(db, restore_to(db, 6, 1)).await.unwrap();

    assert_eq!(*trace.reports.lock(), [ReportPosition::cover(5), ReportPosition::sealed(5, Lsn(11))]);
}

#[tokio::test]
async fn restore_judges_the_target_and_kept_fork_on_the_recorded_version_line() {
    let (trace, acts, records, _) = harness((4, 10, Standing::default()));
    let db = Db(Uuid::from_u128(31));
    let kept = Db(Uuid::from_u128(32));
    records.create_named(acts.cell(), db, &rtdb_cell_records::records::NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    *trace.restore_frontier.lock() = Some(Version(50));
    *trace.restore_marker_lsn.lock() = Some(11);

    let unchanged = acts.restore(db, restore_to(db, 50, 1)).await.unwrap();
    assert!(matches!(unchanged, LifecycleOutcome::Restored { marker_position: 10, receipt: Some(_), .. }));
    assert!(trace.events.lock().is_empty());

    let past = acts.restore(db, restore_to(db, 51, 2)).await.unwrap_err();
    assert_eq!(past.code, rtdb_cell_records::errors::RESTORE_TARGET);

    let restored = acts.restore(db, super::RestoreOrder { keep_as: Some((name("orders-before"), kept)), ..restore_to(db, 40, 3) }).await.unwrap();
    assert!(matches!(restored, LifecycleOutcome::Restored { marker_position: 11, kept: Some(kept_db), .. } if kept_db == kept));
    let binding = records.binding(&Cell::new("c1"), kept).await.unwrap().unwrap();
    assert_eq!(binding.birth.fork_source.unwrap().cut.position, 50);
}

/// A hosted order names the suspension under which its sender looked at the legal holds. It runs under exactly that one.
/// A hold committed after the operator looked is not undone, and the refusal comes before the kept fork.
#[tokio::test]
async fn an_operators_restore_is_refused_after_a_commit_it_did_not_see() {
    let (trace, acts, records, _) = harness((4, 11, Standing::default()));
    let db = Db(Uuid::from_u128(34));
    let kept = Db(Uuid::from_u128(35));
    records.create_named(acts.cell(), db, &NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    let late = acts.restore(db, super::RestoreOrder { keep_as: Some((name("orders-before"), kept)), ..restore_to(db, 6, 1) }).await.unwrap_err();
    assert_eq!(late.code, rtdb_log::errors::HEAD_MOVED);
    assert!(trace.events.lock().is_empty());
    assert_eq!(trace.standing.lock().1, 11);
    assert!(records.binding(&Cell::new("c1"), kept).await.unwrap().is_none());
}

#[tokio::test]
async fn a_restore_runs_only_under_the_suspension_it_names_and_ends_it() {
    use rtdb_cell_records::records::RestoreBasis;
    use rtdb_value::error::{ConflictKind, Kind};

    let db = Db(Uuid::from_u128(33));
    let fence = SuspensionCut { head_position: 10, cut_version: rtdb_value::coord::Version(10), head_version: 4, time_micros: Some(700), frame_digest: Some([7; 32]) };
    let suspended = |epoch: u64, key: &[u8]| Standing::default().suspend_at(
        SuspensionId { database_id: db.0, writer_epoch: epoch, retry_key: key.to_vec(), began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") }, fence, None,
    ).unwrap();
    let order = |position| super::RestoreOrder {
        statement: RestoreStatement { restored: db, basis: RestoreBasis::NoneStands {
            writer_epoch: 3, retry_key: b"looked".to_vec(), fence: TerminalCut { position: 10, time_micros: Some(700) },
        } },
        ..restore_to(db, position, 1)
    };
    let started = |standing: Standing| async move {
        let (trace, acts, records, _) = harness((4, 10, standing));
        records.create_named(acts.cell(), db, &NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
        (trace, acts)
    };

    let resumed = suspended(3, b"looked").after_restore(3).unwrap().unwrap();
    for (standing, kind) in [
        (Standing::default(), ConflictKind::WriterEpochStale),
        (resumed, ConflictKind::WriterEpochStale),
        (suspended(5, b"looked"), ConflictKind::Suspended),
        (suspended(3, b"later"), ConflictKind::Suspended),
    ] {
        let (trace, acts) = started(standing.clone()).await;
        let late = acts.restore(db, order(6)).await.unwrap_err();
        assert!(late.is(&Kind::Conflict(kind)), "{late:?}");
        assert!(trace.events.lock().is_empty(), "a refused order undoes and reports nothing");
        assert_eq!(*trace.standing.lock(), (4, 10, standing), "a refusal leaves the suspension as it was");
    }

    // A hosted caller does not end the freeze of an operator or of Control. It restores under that of another hosted caller.
    let kept = Db(Uuid::from_u128(90));
    for (began_by, runs) in [
        (SuspensionParty::operator("operator"), false),
        (SuspensionParty::Control { principal: "control.fence-rebuild".into() }, false),
        (SuspensionParty::caller("owner"), true),
    ] {
        let frozen = Standing::default().suspend_at(
            SuspensionId { database_id: db.0, writer_epoch: 3, retry_key: b"looked".to_vec(), began_by }, fence, None,
        ).unwrap();
        let (trace, acts) = started(frozen.clone()).await;
        let sender = SuspensionParty::caller("somebody else");
        if runs {
            acts.restore(db, super::RestoreOrder { sender, ..order(6) }).await.unwrap();
            assert!(!trace.standing.lock().2.is_suspended());
        } else {
            let refused = acts.restore(db, super::RestoreOrder {
                sender, keep_as: Some((name("orders-before"), kept)), ..order(6)
            }).await.unwrap_err();
            assert_eq!(refused.code.name, rtdb_value::error::SUSPENDED);
            assert!(trace.events.lock().is_empty());
            assert_eq!(trace.standing.lock().2, frozen);
        }
    }

    // Only a refusal that no repeat can escape is recorded, and never one that can pass.
    let elsewhere = || super::RestoreOrder {
        statement: RestoreStatement { restored: kept, ..order(6).statement }, ..order(6)
    };
    let stamped = || super::RestoreOrder { custody_edep: Some(9), ..order(10) };
    let keeping = || super::RestoreOrder { keep_as: Some((name("orders-before"), kept)), ..order(99) };
    let operators = || restore_to(db, 99, 1);
    let serving = Standing::default();
    let frozen = suspended(3, b"looked");
    for (standing, asked, seal, ends) in [
        (&frozen, order(99), None, true),
        (&frozen, stamped(), None, true),
        (&frozen, elsewhere(), None, true),
        (&frozen, order(6), Some(rtdb_writer::errors::CUT_UNSEALABLE), true),
        (&frozen, order(6), Some(rtdb_fold_persisted::errors::CUT_RETIRED), true),
        (&frozen, order(6), Some(rtdb_writer::errors::RESTORE_CUT), true),
        (&frozen, order(6), Some(rtdb_writer::errors::SEAL_UNAVAILABLE), false),
        (&frozen, order(6), Some(UNAVAILABLE), false),
        (&frozen, order(6), Some(rtdb_log::errors::HEAD_MOVED), false),
        (&frozen, keeping(), None, false),
        (&serving, order(6), None, false),
        (&serving, operators(), None, false),
    ] {
        let (trace, acts) = started(standing.clone()).await;
        *trace.refuse_restore.lock() = seal.map(|code| Anomaly::from_code(code, "refused as the cut is read"));
        let refused = acts.restore(db, asked).await.unwrap_err();
        assert_eq!(*trace.given_up.lock(), if ends { vec![[1; 32]] } else { Vec::new() }, "{refused:?}");
        assert_eq!(*trace.standing.lock(), (4, 10, standing.clone()));
    }

    let (_, acts) = started(frozen.clone()).await;
    for (asked, greatest) in [(order(99), 10), (super::RestoreOrder { custody_edep: Some(9), ..order(99) }, 9)] {
        let ahead = acts.restore(db, asked).await.unwrap_err();
        assert_eq!(ahead.code, rtdb_cell_records::errors::RESTORE_TARGET);
        assert_eq!(ahead.remedy(), Some(rtdb_value::error::Remedy::RestorePastHead { greatest }));
    }

    let (trace, acts) = started(suspended(3, b"looked")).await;
    let stamp = acts.restore(db, super::RestoreOrder { custody_edep: Some(9), ..order(10) }).await.unwrap_err();
    assert_eq!(stamp.code, STANDING_STATE);
    let unchanged = acts.restore(db, order(10)).await.unwrap();
    assert!(matches!(unchanged, LifecycleOutcome::Restored { marker_position: 10, .. }));
    assert!(trace.standing.lock().2.is_suspended(), "a restore to the head undoes nothing and leaves the suspension");

    acts.restore(db, order(6)).await.unwrap();
    assert_eq!(trace.standing.lock().2, Standing::Live {
        service: Service::Serving { retired_through: 3, resumed: None }, quarantine: None,
        retired_move: None, unbound: false,
    });
}

#[tokio::test]
async fn drop_brackets_the_end_seal_writes_drop_evidence_and_a_retry_finishes_the_standing_seal() {
    let (trace, acts, records, _) = harness((4, 10, Standing::default()));
    let db = Db(Uuid::from_u128(40));
    let record = DropRecord { admitted_at_micros: None, unreadable_by_micros: 77, counters: Default::default(), origin: rtdb_cell_records::records::DropOrigin::default(), holds: rtdb_cell_records::records::DropHolds::Unbound };
    records.bind_name(&Cell::new("c1"), &Pool::new("p1"), "orders", db, RouteClaim::Claim).await.unwrap();

    let dropped = acts
        .act(LifecycleAct::Drop { name: name("orders"), db, record: record.clone(), scope: DropScope::Ordinary, lost: None })
        .await
        .unwrap();
    assert_eq!(dropped, LifecycleOutcome::Dropped { database: db, end_position: 10, record: record.clone() });
    assert_eq!(*trace.events.lock(), vec!["cover:v5", "end:v5", "exact:v5", "hygiene"]);
    assert_eq!(records.dropped(&Pool::new("p1"), db).await.unwrap(), Some(record.clone()));
    assert_eq!(records.name(&Pool::new("p1"), "orders").await.unwrap().unwrap().value, rtdb_cell_records::records::NameRecord::Dropped { db });

    trace.events.lock().clear();
    records.forget_drop(&Pool::new("p1"), db).await.unwrap();
    let retry = DropRecord { admitted_at_micros: None, unreadable_by_micros: 999, counters: Default::default(), origin: rtdb_cell_records::records::DropOrigin::default(), holds: rtdb_cell_records::records::DropHolds::Unbound };
    let retried = tokio::time::timeout(
        Duration::from_secs(5),
        acts.act(LifecycleAct::Drop { name: name("orders"), db, record: retry, scope: DropScope::Ordinary, lost: None }),
    ).await.expect("the retry completes under its held turn").unwrap();
    assert_eq!(records.dropped(&Pool::new("p1"), db).await.unwrap(), Some(record));
    assert_eq!(retried, dropped);
    assert_eq!(*trace.events.lock(), vec!["exact:v5", "hygiene"], "a retry seals nothing and only finishes");
    assert_eq!(records.name(&Pool::new("p1"), "orders").await.unwrap().unwrap().value, rtdb_cell_records::records::NameRecord::Dropped { db });
}

/// A wrong answer names a living database of another owner as the successor of the one that the owner lists. The order carries
/// that owner's decision and the answered id, and it must end nothing. The name records may say the same as the wrong answer.
#[tokio::test]
async fn a_drop_ends_only_the_database_that_its_owner_listed_or_what_continues_it() {
    use rtdb_cell_records::records::{DropHolds, DropOrigin, HoldDecision, HoldStatement};

    let [listed, next, last, foreign] = [50, 51, 52, 53].map(|id| Db(Uuid::from_u128(id)));
    let order = |dropped| LifecycleAct::Drop {
        name: name("orders"), db: dropped, scope: DropScope::Ordinary, lost: None,
        record: DropRecord {
            admitted_at_micros: None, unreadable_by_micros: 77, counters: Default::default(), origin: DropOrigin::default(),
            holds: DropHolds::ordered(HoldStatement {
                dropped, listed, restore: None, decision: HoldDecision::ParentEnd { database: Db(Uuid::from_u128(49)), position: 7 },
            }, dropped).unwrap(),
        },
    };
    let (trace, acts, records, _) = harness((4, 10, Standing::default()));
    records.create_named(&Cell::new("c1"), foreign, &NamedRecord {
        succeeds: Some(listed), succeeds_at: Some(4),
        ..NamedRecord::new("foreign", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    }).await.unwrap();
    for id in [last, next] {
        let birth = NamedRecord {
            custody: rtdb_history::disposal::Custody::Managed,
            ..NamedRecord::new("branch", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
        };
        records.create_named(acts.cell(), id, &birth).await.unwrap();
    }
    // The birth of `next` cannot be read, and the births of the others lead elsewhere.
    trace.signed_predecessors.lock().extend([(last, next), (foreign, foreign)]);
    for dropped in [foreign, last, next] {
        assert_eq!(acts.act(order(dropped)).await.unwrap_err().code, rtdb_cell_records::errors::DROP_STATEMENT, "{dropped}");
    }
    assert!(trace.events.lock().is_empty());
    assert_eq!(*trace.standing.lock(), (4, 10, Standing::default()));

    let exemption = HoldStatement { dropped: last, listed: last, restore: None, decision: HoldDecision::TargetOnly };
    let mut exempt = order(last);
    let LifecycleAct::Drop { record, .. } = &mut exempt else { unreachable!() };
    record.holds = DropHolds::ordered(exemption, last).unwrap();
    assert_eq!(acts.act(exempt).await.unwrap_err().code, rtdb_cell_records::errors::DROP_STATEMENT);
    assert!(trace.events.lock().is_empty());
    trace.signed_predecessors.lock().insert(next, listed);
    let dropped = acts.act(order(last)).await.unwrap();
    // The disposal took the births, and the answer was lost.
    trace.signed_predecessors.lock().clear();
    assert_eq!(acts.act(order(last)).await.unwrap(), dropped);
}

#[tokio::test]
async fn a_quarantined_database_is_dropped_only_by_an_explicit_drop_of_the_quarantined_database() {
    let quarantined = Standing::default()
        .step(StandingEvent::RecordQuarantine(Quarantine { evidence_digest: [9; 32], verified_through: None }))
        .unwrap();
    let (trace, acts, records, _) = harness((4, 10, quarantined));
    let db = Db(Uuid::from_u128(41));
    let record = DropRecord { admitted_at_micros: None, unreadable_by_micros: 77, counters: Default::default(), origin: rtdb_cell_records::records::DropOrigin::default(), holds: rtdb_cell_records::records::DropHolds::Unbound };

    let refused = acts
        .act(LifecycleAct::Drop { name: name("orders"), db, record: record.clone(), scope: DropScope::Ordinary, lost: None })
        .await
        .unwrap_err();
    assert_eq!(refused.code.name, rtdb_value::error::WRITER_QUARANTINED);
    assert!(trace.events.lock().is_empty(), "a refused drop reports and seals nothing");
    assert_eq!(records.dropped(&Pool::new("p1"), db).await.unwrap(), None);

    for scope in [
        DropScope::Quarantined { version: 3, evidence_digest: [9; 32] },
        DropScope::Quarantined { version: 4, evidence_digest: [8; 32] },
    ] {
        assert!(acts.act(LifecycleAct::Drop { name: name("orders"), db, record: record.clone(), scope, lost: None }).await.is_err());
        assert!(trace.events.lock().is_empty());
    }
    let scope = DropScope::Quarantined { version: 4, evidence_digest: [9; 32] };
    let dropped = acts
        .act(LifecycleAct::Drop { name: name("orders"), db, record: record.clone(), scope, lost: None })
        .await
        .unwrap();
    assert_eq!(dropped, LifecycleOutcome::Dropped { database: db, end_position: 10, record: record.clone() });
    assert_eq!(*trace.events.lock(), vec!["cover:v5", "end:v5", "exact:v5", "hygiene"]);

    for (named, scope) in [
        ("orders", DropScope::Quarantined { version: 5, evidence_digest: [9; 32] }),
        ("other", DropScope::Quarantined { version: 4, evidence_digest: [9; 32] }),
    ] {
        let late = acts.act(LifecycleAct::Drop { name: name(named), db, record: record.clone(), scope, lost: None }).await.unwrap_err();
        assert!(late.is_gone(), "the database is dropped and in no quarantine: {late}");
    }
}

/// The dues of an ended database are written only by the step that ends or disposes of it.
#[tokio::test]
async fn an_act_on_a_living_database_writes_no_due_once_the_head_has_ended() {
    let db = Db(Uuid::from_u128(43));
    let id = SuspensionId { database_id: db.0, writer_epoch: 4, retry_key: b"late".to_vec(), began_by: SuspensionParty::caller("owner") };
    let cut = TerminalCut { position: 10, time_micros: None };
    let sealed = TerminalDecision::Sealed { successor: Uuid::from_u128(44), capture_digest: [1; 32], end_position: 10, evidence_digest: [2; 32] };
    let lost = TerminalDecision::Lost { successor: Uuid::from_u128(44), end_position: 10 };
    for (end, gone) in [(TerminalDecision::Dropped { end_position: 10 }, true), (sealed, true), (lost, false)] {
        let refused = |answer: Result<LifecycleOutcome>, act: &str| {
            let error = answer.unwrap_err();
            assert_eq!(error.is_gone(), gone, "{act} after {end:?}: {error}");
            assert!(gone || error.code == STANDING_STATE, "{act} after {end:?}: {error}");
        };
        let (trace, acts, _, _) = harness((5, 10, Standing::Ended(end.clone())));
        refused(acts.suspend(db, id.clone()).await, "a suspension");
        refused(acts.resume(db, &lifts(4, b"late"), cut, test_resume_order(1)).await, "a resume");
        refused(acts.seal_terminal(db, terminal_evidence(db)).await, "a seal that is not the recorded one");
        refused(acts.clear_quarantine(db, &[2]).await, "the end of a quarantine");
        let time = acts.read(crate::lifecycle::desk::LifecycleRead::RestoreTime { db, as_of_micros: 55 }).await.unwrap_err();
        assert_eq!(time.is_gone(), gone, "the time of a restore after {end:?}: {time}");
        if gone {
            refused(acts.act(loss_of(db, Db(Uuid::from_u128(45)), "terminated by the operator")).await, "a declared loss");
        }
        assert!(trace.derived.lock().is_empty(), "nothing reads the storage of an ended database");
        assert!(trace.events.lock().is_empty() && trace.reports.lock().is_empty());

        // The Drop lands on another node after the act judged the head.
        let (trace, acts, _, _) = harness((4, 10, Standing::default()));
        *trace.ends_while_deriving.lock() = Some(end.clone());
        refused(acts.suspend(db, id.clone()).await, "a suspension that began before the end");
        assert_eq!(trace.standing.lock().2, Standing::Ended(end.clone()));
        assert!(trace.events.lock().is_empty() && trace.reports.lock().is_empty(), "no due of a parked database is written");
    }

    // An End can still land between that read and the write of the cover. Its exact report outranks the cover.
    let disposal = DueSet::from_iter([DuePurpose::Dispose { at_micros: 0 }]);
    let late = DueSet::from_iter([DuePurpose::PinExpiry { at_micros: 7 }]);
    let ended = ReportPosition::sealed(5, Lsn(10));
    assert_eq!(DueSet::apply_report(Some((ended, &disposal)), ReportPosition::cover(5), late), rtdb_cell_due::due::ReportApplied::Ignored);
}

fn quarantine_evidence(db: Db) -> QuarantineEvidenceRecord {
    QuarantineEvidenceRecord { database: db, genesis: vec![1], held: Some(vec![2]), sent: vec![3] }
}

/// A harness over a database quarantined by `evidence`, recorded as the equivocation records it.
async fn quarantined_harness(evidence: &QuarantineEvidenceRecord) -> (Arc<Trace>, Arc<LifecycleActs>, ControlRecords) {
    let quarantined = Standing::default()
        .step(StandingEvent::RecordQuarantine(Quarantine { evidence_digest: evidence.digest(), verified_through: None }))
        .unwrap();
    let (trace, acts, records, _) = harness((4, 10, quarantined));
    let key = records.quarantine_evidence_key(&Cell::new("c1"), evidence.database, &evidence.digest()).unwrap();
    records.quarantine_evidence().create(&key, evidence).await.unwrap();
    (trace, acts, records)
}

#[tokio::test]
async fn accepting_a_quarantine_verifies_the_held_bound_installs_its_successor_then_clears_and_seats() {
    let db = Db(Uuid::from_u128(52));
    let evidence = quarantine_evidence(db);
    let (trace, acts, _) = quarantined_harness(&evidence).await;
    *trace.verified_bound.lock() = Some(10);

    let other = acts.act(LifecycleAct::ClearQuarantine { name: name("orders"), db, seal: vec![9] }).await.unwrap_err();
    assert_eq!(other.code.name, rtdb_value::error::WRITER_QUARANTINED, "only the held batch's seal is accepted");
    assert!(trace.events.lock().is_empty());

    *trace.successor_outside_bound.lock() = true;
    let outside = acts.act(LifecycleAct::ClearQuarantine { name: name("orders"), db, seal: vec![2] }).await.unwrap_err();
    assert_eq!(outside.code.name, "rtdb.multi/quarantine-head-outside-bound");
    assert_eq!(*trace.events.lock(), vec!["verify-bound", "seal:v5", "successor-outside-bound"]);
    let Standing::Live { quarantine: Some(kept), .. } = trace.standing.lock().2 else {
        panic!("a quarantine whose successor is outside the bound stays");
    };
    assert_eq!(kept.verified_through, Some(10));
    trace.events.lock().clear();

    *trace.successor_outside_bound.lock() = false;
    let cleared = acts.act(LifecycleAct::ClearQuarantine { name: name("orders"), db, seal: vec![2] }).await.unwrap();
    assert_eq!(cleared, LifecycleOutcome::QuarantineCleared { database: db });
    assert_eq!(
        *trace.events.lock(),
        vec!["verify-bound", "install-successor:@10", "seal:v7", "exact:v7", "hygiene", "cover:v0", "seat:v8:e1", "exact:v8", "hygiene"],
        "a verified bound is recorded once; the quarantine clears only after its successor is installed"
    );
    assert!(!trace.standing.lock().2.is_quarantined());

    trace.events.lock().clear();
    assert_eq!(acts.act(LifecycleAct::ClearQuarantine { name: name("orders"), db, seal: vec![2] }).await.unwrap(), cleared);
    assert!(trace.events.lock().is_empty(), "a retry after the clearance replays it");
}

/// The wake after a clearance fails. The pool is already asked for a writer, and a repeat of the clearance seats it, because
/// the epoch of the quarantined writer is retired and none is in force.
#[tokio::test]
async fn a_clearance_whose_wake_fails_leaves_a_due_that_seats_the_writer() {
    let db = Db(Uuid::from_u128(53));
    let (trace, acts, _) = quarantined_harness(&quarantine_evidence(db)).await;
    *trace.verified_bound.lock() = Some(10);
    if let Standing::Live { service: Service::Serving { retired_through, .. }, .. } = &mut trace.standing.lock().2 {
        *retired_through = 3;
    }
    *trace.fail_next_seat.lock() = true;
    acts.clear_quarantine(db, &[2]).await.unwrap_err();
    assert!(!trace.standing.lock().2.is_quarantined());
    assert_eq!(trace.events.lock()[..].iter().rev().take(2).collect::<Vec<_>>(), ["seat-failed:e4", "cover:v0"], "the due is armed before the wake");
    trace.events.lock().clear();

    acts.clear_quarantine(db, &[2]).await.unwrap();
    assert_eq!(*trace.events.lock(), vec!["cover:v0", "seat:v8:e4", "exact:v8", "hygiene"]);
    trace.events.lock().clear();
    acts.clear_quarantine(db, &[2]).await.unwrap();
    assert!(trace.events.lock().is_empty(), "a writer in force is left alone");
}

/// A writer closed before anyone recorded its equivocation leaves the report on its tenancy. The next wake records it and
/// seats nobody.
#[tokio::test]
async fn a_report_left_by_a_closed_writer_is_recorded_before_the_next_seat() {
    let db = Db(Uuid::from_u128(59));
    let (trace, acts, records, residency) = harness((4, 10, Standing::default()));
    let report = EquivocationReport { genesis: vec![1], held: Some(vec![2]), sent: vec![3], recorded: false };
    residency.tenancy(db).owe_incident(report);
    assert!(residency.get(db).is_some(), "an owed report outlives the last caller's handle");

    let refused = acts.wake(db, super::WakeBasis::Ordinary, crate::seat::SeatKind::Serving).await.unwrap_err();
    assert_eq!(refused.code.name, rtdb_value::error::WRITER_QUARANTINED);
    assert!(trace.standing.lock().2.is_quarantined());
    assert!(!trace.events.lock().iter().any(|event| event.starts_with("seat:")));
    let evidence = quarantine_evidence(db);
    assert_eq!(records.read_quarantine_evidence(&Cell::new("c1"), db, &evidence.digest()).await.unwrap(), evidence);
    assert!(residency.get(db).is_none(), "a recorded report is forgotten");
}

/// A Move that finds the equivocation of the writer records it and is refused. Nothing moved, so nobody may be told that it
/// did, and the refusal says for certain that nothing was applied. (Unrun.)
#[tokio::test]
async fn a_move_over_a_writer_that_equivocated_is_refused_and_records_the_quarantine() {
    use rtdb_cell_membership::dispatch::DispatchBudget;

    for (id, recorded) in [(61, false), (62, true)] {
        let db = Db(Uuid::from_u128(id));
        let (trace, acts, _, residency) = harness((4, 10, Standing::default()));
        residency.tenancy(db).owe_incident(EquivocationReport { genesis: vec![1], held: Some(vec![2]), sent: vec![3], recorded });

        let budget = DispatchBudget::standard(&rtdb_effects::system::monotonic());
        let refused = acts.move_writer(db, &budget).await.unwrap_err();
        assert_eq!(refused.code.name, rtdb_value::error::WRITER_QUARANTINED);
        assert_eq!(refused.effect(), rtdb_value::error::OutcomeEffect::NotApplied);
        assert_eq!(trace.standing.lock().2.is_quarantined(), !recorded, "a recorded incident is not marked again");
        assert!(!trace.events.lock().iter().any(|event| event.starts_with("fence")), "no fence was asked for");
        assert!(residency.get(db).is_none(), "nobody holds the database");

        assert!(acts.move_writer(db, &budget).await.unwrap().is_none(), "the next Move finds no writer here");
    }
}

/// A report the writer had recorded before it answered only releases its seat. The operator may have resolved the incident
/// since, so the head is not marked a second time.
#[tokio::test]
async fn a_report_the_writer_recorded_is_never_recorded_again() {
    let db = Db(Uuid::from_u128(60));
    let (trace, acts, records, residency) = harness((4, 10, Standing::default()));
    let report = EquivocationReport { genesis: vec![1], held: Some(vec![2]), sent: vec![3], recorded: true };
    residency.tenancy(db).owe_incident(report);

    let rolled = acts.roll(db, crate::lifecycle::seats::no_reopening()).await;
    assert!(matches!(rolled, Ok(Rolled::Released)));
    assert!(!trace.standing.lock().2.is_quarantined());
    assert!(!trace.events.lock().iter().any(|event| event.starts_with("seal:")));
    assert!(records.read_quarantine_evidence(&Cell::new("c1"), db, &quarantine_evidence(db).digest()).await.is_err());
    assert!(residency.get(db).is_none());
}

/// An incident without a held batch can be dropped. No seal clears it, not even the send it records.
#[tokio::test]
async fn no_seal_clears_an_incident_that_records_no_held_batch() {
    let db = Db(Uuid::from_u128(58));
    let evidence = QuarantineEvidenceRecord { held: None, ..quarantine_evidence(db) };
    let (trace, acts, _) = quarantined_harness(&evidence).await;
    *trace.verified_bound.lock() = Some(10);
    for seal in [Vec::new(), vec![2], evidence.sent.clone()] {
        let refused = acts.act(LifecycleAct::ClearQuarantine { name: name("orders"), db, seal }).await.unwrap_err();
        assert_eq!(refused.code.name, rtdb_value::error::WRITER_QUARANTINED);
    }
    assert!(trace.events.lock().is_empty());
    assert!(trace.standing.lock().2.is_quarantined());
}

#[tokio::test]
async fn lost_roll_reply_reopens_the_installed_revision_before_clearance() {
    let db = Db(Uuid::from_u128(57));
    let (trace, acts, _) = quarantined_harness(&quarantine_evidence(db)).await;
    *trace.verified_bound.lock() = Some(10);
    *trace.lose_roll_reply.lock() = true;
    let lost = acts.clear_quarantine(db, &[2]).await.unwrap_err();
    assert_eq!(lost.code, rtdb_log::errors::LOG_UNKNOWN);
    assert_eq!(trace.standing.lock().0, 6);
    assert!(trace.standing.lock().2.is_quarantined());
    assert_eq!(*trace.events.lock(), vec!["verify-bound", "seal:v5", "install-successor:@10"]);
    trace.events.lock().clear();

    assert_eq!(acts.clear_quarantine(db, &[2]).await.unwrap(), LifecycleOutcome::QuarantineCleared { database: db });
    assert_eq!(*trace.events.lock(), vec![
        "verify-bound", "reopen-successor:v6", "seal:v7", "exact:v7", "hygiene", "cover:v0", "seat:v8:e1", "exact:v8", "hygiene",
    ]);
}

#[tokio::test]
async fn a_delayed_clearance_cannot_clear_a_second_incident_at_the_same_position() {
    let db = Db(Uuid::from_u128(55));
    let evidence = quarantine_evidence(db);
    let (trace, acts, _) = quarantined_harness(&evidence).await;
    let second = QuarantineEvidenceRecord { sent: vec![4], ..evidence };
    let replacement = Quarantine { evidence_digest: second.digest(), verified_through: None };
    *trace.verified_bound.lock() = Some(10);
    *trace.quarantine_after_roll.lock() = Some(replacement);

    let error = acts.act(LifecycleAct::ClearQuarantine { name: name("orders"), db, seal: vec![2] }).await.unwrap_err();
    assert_eq!(error.code, rtdb_log::errors::HEAD_MOVED);
    assert_eq!(*trace.events.lock(), vec!["verify-bound", "seal:v5", "install-successor:@10"]);
    assert!(matches!(trace.standing.lock().2, Standing::Live { quarantine: Some(mark), .. } if mark == replacement));
}

#[tokio::test]
async fn clearance_cannot_borrow_a_second_roll_even_with_identical_standing() {
    let db = Db(Uuid::from_u128(56));
    let (trace, acts, records) = quarantined_harness(&quarantine_evidence(db)).await;
    *trace.verified_bound.lock() = Some(10);
    *trace.replace_after_roll.lock() = true;
    let err = acts.clear_quarantine(db, &[2]).await.unwrap_err();
    assert_eq!(err.code, rtdb_log::errors::HEAD_MOVED);
    assert!(trace.standing.lock().2.is_quarantined());

    let cell = Cell::new("c1");
    let second = QuarantineEvidenceRecord { sent: vec![4], ..quarantine_evidence(db) };
    let key = records.quarantine_evidence_key(&cell, db, &second.digest()).unwrap();
    records.quarantine_evidence().create(&key, &second).await.unwrap().applied().unwrap();
    for incident in [quarantine_evidence(db), second] {
        assert_eq!(records.read_quarantine_evidence(&cell, db, &incident.digest()).await.unwrap(), incident);
    }
}

#[tokio::test]
async fn accepting_quarantine_reseats_above_an_interrupted_resume_epoch() {
    let db = Db(Uuid::from_u128(54));
    let evidence = quarantine_evidence(db);
    let (trace, acts, _) = quarantined_harness(&evidence).await;
    let fence = SuspensionCut { head_version: 4, head_position: 10, cut_version: rtdb_value::coord::Version(10), time_micros: None, frame_digest: None };
    let identity = SuspensionId { database_id: db.0, writer_epoch: 3, retry_key: b"suspend".to_vec(), began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
    let selected = ResumeSelection {
        order: test_resume_order(1), pool: Pool::new("p1"), fence, cut: fence,
        verified_through: 10, successor_epoch: 6, fence_sealed: None, sealed: None, due: DueSet::empty(),
    };
    let pending = Standing::default().suspend_at(identity, fence, None).unwrap()
        .step(StandingEvent::BeginResume {
            expected_head: ExpectedHead { position: 10, version: 4 }, retire_through: 3, selected: Box::new(selected),
        }).unwrap()
        .step(StandingEvent::RecordQuarantine(Quarantine { evidence_digest: evidence.digest(), verified_through: None }))
        .unwrap();
    *trace.standing.lock() = (7, 10, pending);
    *trace.verified_bound.lock() = Some(10);

    let cleared = acts.act(LifecycleAct::ClearQuarantine { name: name("orders"), db, seal: vec![2] }).await.unwrap();
    assert_eq!(cleared, LifecycleOutcome::QuarantineCleared { database: db });
    assert!(trace.events.lock().iter().any(|event| event.starts_with("seat:") && event.ends_with(":e7")));
    assert!(matches!(&trace.standing.lock().2, Standing::Live {
        service: Service::Serving { retired_through: 6, resumed: None }, quarantine: None,
        ..
    }));
}

#[tokio::test]
async fn accepting_a_quarantine_refuses_evidence_its_standing_does_not_reference() {
    let db = Db(Uuid::from_u128(53));
    let evidence = quarantine_evidence(db);
    let standing = Standing::default()
        .step(StandingEvent::RecordQuarantine(Quarantine { evidence_digest: evidence.digest(), verified_through: None }))
        .unwrap();
    let (trace, acts, records, _) = harness((4, 10, standing));
    *trace.verified_bound.lock() = Some(10);
    let key = records.quarantine_evidence_key(&Cell::new("c1"), db, &evidence.digest()).unwrap();
    let forged = QuarantineEvidenceRecord { sent: vec![4], ..evidence };
    assert!(matches!(records.quarantine_evidence().create(&key, &forged).await.unwrap(), rtdb_store::register::CasOutcome::Applied(_)));

    let refused = acts.act(LifecycleAct::ClearQuarantine { name: name("orders"), db, seal: vec![2] }).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_records::errors::QUARANTINE_EVIDENCE);
    assert!(trace.events.lock().is_empty());
    assert!(trace.standing.lock().2.is_quarantined());
}

#[tokio::test]
async fn terminal_dispatch_returns_the_exact_work_before_reading_the_head() {
    let (trace, acts, _, _) = harness((4, 10, Standing::default()));
    *trace.standing_refusal.lock() = Some(rtdb_log::moving(Uuid::from_u128(62)));
    let db = Db(Uuid::from_u128(50));
    let evidence = terminal_evidence(db);
    let act = LifecycleAct::SealTerminal { db, evidence: evidence.clone() };
    let ActDispatch::SealTerminal(seal) = acts.dispatch_act(act.clone()).await.unwrap() else {
        panic!("terminal work ran during dispatch");
    };
    assert_eq!((seal.db, seal.evidence), (db, evidence));
    assert_eq!(acts.act(act).await.unwrap_err().code, rtdb_log::errors::MOVING);
    assert!(trace.events.lock().is_empty());
}

#[tokio::test]
async fn terminal_seal_writes_its_evidence_before_the_end_it_references_and_is_refused_while_quarantined() {
    let db = Db(Uuid::from_u128(50));
    let quarantine = quarantine_evidence(db);
    let (trace, acts, records) = quarantined_harness(&quarantine).await;
    *trace.verified_bound.lock() = Some(10);
    let evidence = terminal_evidence(db);
    let cell = Cell::new("c1");
    let prefix = ControlFamily::TerminalSealEvidence.prefix(cell.as_str(), &[&db.to_string()]).unwrap();

    let refused = acts.act(LifecycleAct::SealTerminal { db, evidence: evidence.clone() }).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_records::standing::StandingRefusal::Quarantined.into_anomaly().code);
    assert!(records.terminal_evidence().scan_page(&prefix, None, 1).await.unwrap().0.is_empty());
    assert!(trace.events.lock().is_empty());

    acts.act(LifecycleAct::ClearQuarantine { name: name("orders"), db, seal: quarantine.held.clone().unwrap() }).await.unwrap();
    trace.events.lock().clear();
    let predecessor = trace.standing.lock().0;
    let sealed = acts.act(LifecycleAct::SealTerminal { db, evidence: evidence.clone() }).await.unwrap();
    assert_eq!(sealed, LifecycleOutcome::TerminalSealed {
        database: db, successor: evidence.successor, end_position: 10, end_version: predecessor + 1,
    });
    assert_eq!(records.read_terminal_evidence(&cell, db, predecessor + 1).await.unwrap(), evidence);
    let Standing::Ended(TerminalDecision::Sealed { evidence_digest, .. }) = trace.standing.lock().2.clone() else {
        panic!("the End carries the terminal decision");
    };
    assert_eq!(evidence_digest, evidence.digest());
}

fn terminal_evidence(db: Db) -> TerminalSealEvidenceRecord {
    TerminalSealEvidenceRecord {
        database: db,
        successor: Uuid::from_u128(51),
        cut_version: Version(10),
        cut_time_micros: None,
        capture_digest: [7; 32],
        sealed_batch: None,
        split_children: Vec::new(),
        split_source: None,
        retain_for: 0,
        retain_until_micros: None,
    }
}

#[tokio::test]
async fn a_split_ends_the_parked_head_past_the_cut_and_records_its_exact_seal() {
    let (trace, acts, records, _) = harness((4, 9, Standing::default()));
    let db = Db(Uuid::from_u128(50));
    let children = vec![(Db(Uuid::from_u128(51)), [1; 32]), (Db(Uuid::from_u128(52)), [2; 32])];
    let split = TerminalSealEvidenceRecord {
        successor: Uuid::nil(), cut_time_micros: Some(100), split_children: children.clone(), ..terminal_evidence(db)
    };
    // The awake head reports 9, and its writer parks at 13, past the cut at 10.
    *trace.parks_at.lock() = Some((5, 13));
    let kept = KeptSeal { seal: b"the seal of the batch at 10".to_vec(), frame: b"the frame at 10".to_vec() };
    *trace.cut_seal.lock() = Some(kept.clone());
    let sealed = acts.seal_terminal(db, split.clone()).await.unwrap();
    assert_eq!(sealed, LifecycleOutcome::TerminalSplit { database: db, children, end_position: 13, end_version: 6 });
    let recorded = records.read_terminal_evidence(&Cell::new("c1"), db, 6).await.unwrap();
    assert_eq!((recorded.cut_version, recorded.sealed_batch.as_ref()), (Version(10), Some(&kept)));
    assert_eq!(recorded.digest(), split.digest(), "the order's digest names nothing that the node added");
    assert_eq!(acts.seal_terminal(db, split).await.unwrap(), sealed, "a repeat of the order finds its own end");
}

#[tokio::test]
async fn a_successor_seal_still_needs_the_head_at_its_cut() {
    let (trace, acts, _, _) = harness((4, 9, Standing::default()));
    let db = Db(Uuid::from_u128(50));
    let refused = acts.seal_terminal(db, terminal_evidence(db)).await.unwrap_err();
    assert_eq!(refused.code, rtdb_log::errors::HEAD_MOVED);
    assert_eq!(*trace.standing.lock(), (4, 9, Standing::default()));
}

#[tokio::test]
async fn a_database_that_no_writer_opened_ends_at_the_head_that_the_refused_order_was_told() {
    let (trace, acts, records, _) = harness((1, 9, Standing::default()));
    *trace.unopened.lock() = true;
    let db = Db(Uuid::from_u128(50));
    let inherited = TerminalSealEvidenceRecord { cut_version: Version(9), ..terminal_evidence(db) };
    for _ in 0..2 {
        let refused = acts.seal_terminal(db, inherited.clone()).await.unwrap_err();
        assert_eq!(refused.moved_head().expect("the refusal tells the head that stands").position, 10);
        assert_eq!(trace.standing.lock().1, 10, "the first writer signed one birth record, and a repeat signs none");
    }
    let prefix = ControlFamily::TerminalSealEvidence.prefix("c1", &[&db.to_string()]).unwrap();
    assert!(records.terminal_evidence().scan_page(&prefix, None, 1).await.unwrap().0.is_empty());

    let ended = acts.seal_terminal(db, terminal_evidence(db)).await.unwrap();
    assert!(matches!(ended, LifecycleOutcome::TerminalSealed { end_position: 10, .. }));
}

#[tokio::test]
async fn a_lost_terminal_end_does_not_block_a_seal_at_a_later_head() {
    let (trace, acts, records, _) = harness((4, 10, Standing::default()));
    let gate = Arc::new(TerminalCasGate::default());
    *trace.terminal_cas_gate.lock() = Some(Arc::clone(&gate));
    let db = Db(Uuid::from_u128(50));
    let first = terminal_evidence(db);
    let second = TerminalSealEvidenceRecord { cut_version: Version(11), successor: Uuid::from_u128(52), ..first.clone() };
    let cell = Cell::new("c1");
    let first_key = records.terminal_evidence_key(&cell, db, 4).unwrap();

    let (first_result, ()) = futures::join!(acts.seal_terminal(db, first.clone()), async {
        gate.reached.notified().await;
        assert_eq!(records.terminal_evidence().read(&first_key).await.unwrap().unwrap().value, first);
        *trace.standing.lock() = (5, 11, Standing::default());
        gate.proceed.notify_one();
    });

    assert_eq!(first_result.unwrap_err().code, rtdb_log::errors::LOG_UNKNOWN);
    assert_eq!(*trace.standing.lock(), (5, 11, Standing::default()));
    let sealed = acts.seal_terminal(db, second.clone()).await.unwrap();
    assert_eq!(sealed, LifecycleOutcome::TerminalSealed {
        database: db, successor: second.successor, end_position: 11, end_version: 6,
    });
    assert_eq!(acts.seal_terminal(db, second.clone()).await.unwrap(), sealed);
    assert_eq!(records.terminal_evidence().read(&first_key).await.unwrap().unwrap().value, first);
    let replayed = acts.read(crate::lifecycle::desk::LifecycleRead::ReplayTerminal { db }).await.unwrap();
    assert_eq!(replayed, crate::lifecycle::desk::LifecycleReadAnswer::Terminal(
        crate::lifecycle::desk::TerminalReplay::Sealed {
            decision: TerminalDecision::Sealed {
                successor: second.successor, capture_digest: second.capture_digest,
                end_position: 11, evidence_digest: second.digest(),
            },
            evidence: second,
        },
    ));
}

#[tokio::test]
async fn competing_evidence_at_the_same_predecessor_is_busy() {
    let (trace, acts, records, _) = harness((4, 10, Standing::default()));
    let db = Db(Uuid::from_u128(50));
    let first = terminal_evidence(db);
    let key = records.terminal_evidence_key(&Cell::new("c1"), db, 4).unwrap();
    records.terminal_evidence().create(&key, &first).await.unwrap();
    let competitor = TerminalSealEvidenceRecord { successor: Uuid::from_u128(52), ..first.clone() };

    let busy = acts.seal_terminal(db, competitor).await.unwrap_err();
    assert_eq!(busy.code, rtdb_log::errors::LOG_BUSY);
    assert_eq!(busy.context.get("predecessor").and_then(serde_json::Value::as_u64), Some(4));
    assert_eq!(*trace.standing.lock(), (4, 10, Standing::default()));
    assert_eq!(records.terminal_evidence().read(&key).await.unwrap().unwrap().value, first);
}

#[tokio::test]
async fn a_keeper_move_fence_refuses_fresh_terminal_seal_before_staging_evidence() {
    let (trace, acts, records, _) = harness((4, 10, Standing::default()));
    let db = Db(Uuid::from_u128(50));
    let id = Uuid::from_u128(62);
    *trace.standing_refusal.lock() = Some(rtdb_log::moving(id));
    let refused = acts.seal_terminal(db, terminal_evidence(db)).await.unwrap_err();
    assert_eq!(refused.code, rtdb_log::errors::MOVING);
    let key = records.terminal_evidence_key(&Cell::new("c1"), db, 4).unwrap();
    assert!(records.terminal_evidence().read(&key).await.unwrap().is_none());
}

#[tokio::test]
async fn a_pool_move_preserves_the_sources_suspension_for_the_destination() {
    let id = SuspensionId { database_id: Uuid::from_u128(60), writer_epoch: 4, retry_key: b"move".to_vec(), began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
    let (source_trace, source, source_records, _) = harness((4, 10, Standing::default()));
    let db = Db(id.database_id);
    let cell = Cell::new("c1");
    let (from, to) = (Pool::new("p1"), Pool::new("p2"));
    source_records.bind_name(&cell, &from, "orders", db, RouteClaim::Claim).await.unwrap();
    let relocation = Relocation::Balance(Uuid::from_u128(61));
    let MoveReservation::Selected(stamp) = source_records.reserve_route_move(
        &cell, &from, &to, db, RouteGeneration::FIRST, &relocation, MoveAdmission::Order { name: None },
    ).await.unwrap() else { panic!("expected a selected move") };
    let authority = MoveAuthority::Route(stamp);
    let early = source.act(LifecycleAct::MarkMoved { name: Some(name("orders")), db, to_pool: to.clone(), authority: authority.clone() }).await.unwrap_err();
    assert_eq!(early.code, rtdb_cell_records::errors::MOVE_CONFLICT, "a name says Moved only once its database moved");
    source.suspend(db, id.clone()).await.unwrap();
    let suspended = source_trace.standing.lock().2.clone();
    source_trace.events.lock().clear();

    let moved = source.act(LifecycleAct::MovePool { db, to_pool: to.clone(), authority: authority.clone() }).await.unwrap();
    assert_eq!(moved, LifecycleOutcome::Moved { database: db, to_pool: Pool::new("p2"), end_position: 10 });
    assert_eq!(*source_trace.events.lock(), vec!["prepare-move:v5"]);
    source_trace.events.lock().clear();
    assert_eq!(source.act(LifecycleAct::MovePool { db, to_pool: to.clone(), authority: authority.clone() }).await.unwrap(), moved);
    assert_eq!(*source_trace.events.lock(), vec!["prepare-move:v5"]);
    assert_eq!(
        source_records.name(&Pool::new("p1"), "orders").await.unwrap().unwrap().value.serving(),
        Some(db),
        "the source's name binds the database until the route moves"
    );
    let (destination_trace, destination, _) = harness_for_pool(to.clone(), &source_records, (0, 10, Standing::default()));
    *destination_trace.carried.lock() = suspended;
    destination.act(LifecycleAct::Adopt {
        name: Some(name("orders")), db, from_pool: from.clone(), authority: authority.clone(),
    }).await.unwrap();
    assert_eq!(source_records.name(&to, "orders").await.unwrap().unwrap().value.serving(), Some(db));
    assert_eq!(source_records.read_named_route(&cell, "orders").await.unwrap().unwrap().value.pool, from);
    assert_eq!(source_records.publish_route_move(&cell, &from, db, &relocation).await.unwrap(), Some(stamp));
    let marked = source.act(LifecycleAct::MarkMoved { name: Some(name("orders")), db, to_pool: to.clone(), authority: authority.clone() }).await.unwrap();
    assert_eq!(marked, LifecycleOutcome::MoveMarked { database: db, to_pool: to.clone() });
    assert_eq!(
        source_records.name(&Pool::new("p1"), "orders").await.unwrap().unwrap().value,
        rtdb_cell_records::records::NameRecord::Moved { db, pool: Pool::new("p2") }
    );
    source_records.release_route_move(&cell, &from, db, &relocation).await.unwrap();
    source_records.bind_name(&cell, &from, "orders", db, RouteClaim::Keep).await.unwrap();
    let returned = source_records.move_route(&cell, "orders", &to, &from, db).await.unwrap();
    let next = Relocation::Balance(Uuid::from_u128(62));
    assert!(matches!(source_records.reserve_route_move(
        &cell, &from, &to, db, returned.generation, &next, MoveAdmission::Order { name: None },
    ).await.unwrap(), MoveReservation::Selected(_)));
    *source_trace.standing.lock() = (12, 24, Standing::default());
    source_trace.events.lock().clear();
    assert_eq!(source.move_out(db, to, &authority).await.unwrap_err().code, rtdb_cell_records::errors::MOVE_CONFLICT);
    assert!(source_trace.events.lock().is_empty());
    let Standing::Live { service: Service::Suspended { identity, .. }, .. } = destination_trace.standing.lock().2.clone() else {
        panic!("a suspended database stays suspended across a pool move");
    };
    assert_eq!(identity, id);
}

#[tokio::test]
async fn declared_loss_waits_the_quiet_window_births_the_successor_then_ends_the_lost_database() {
    let (trace, acts, records, _) = harness((4, 10, Standing::default()));
    let lost = Db(Uuid::from_u128(70));
    let successor = Db(Uuid::from_u128(71));
    records.create_named(acts.cell(), lost, &NamedRecord {
        custody: rtdb_history::disposal::Custody::Managed,
        ..NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    }).await.unwrap();
    records.bind_name(&Cell::new("c1"), &Pool::new("p1"), "orders", lost, RouteClaim::Claim).await.unwrap();

    let request = LifecycleAct::DeclareLost {
            custody_edep: None,
            name: name("orders"),
            db: lost,
            successor: (name("orders"), successor),
            expected_version: 4,
            window: Duration::from_secs(60),
            stated: stated(),
            evidence: crate::decide::LossEvidence {
                keepers: vec![1, 2],
                replaced: Vec::new(),
                terminated: vec!["i-1".into(), "i-2".into()],
                statement: "terminated by the operator".into(),
                confirmed: true,
            },
    };
    *trace.fail_next_exact_report.lock() = true;
    assert!(acts.act(request.clone()).await.is_err());
    let outcome = acts.act(request).await.unwrap();
    assert_eq!(trace.births.lock().len(), 1);
    assert!(matches!(outcome, LifecycleOutcome::Lost { database, successor: s, end_position: 10, .. } if database == lost && s == successor));
    let events = trace.events.lock().clone();
    assert_eq!(events[0], "quiet");
    assert_eq!(events[1], format!("birth:{successor}"));
    assert!(events.iter().position(|event| event == "lost:v5") > events.iter().position(|event| *event == format!("birth:{successor}")));
    let birth = records.binding(&Cell::new("c1"), successor).await.unwrap().unwrap().birth;
    assert_eq!(birth.custody, rtdb_history::disposal::Custody::Managed);
    assert_eq!((birth.succeeds, birth.succeeds_at), (Some(lost), Some(4)));
    assert_eq!(
        records.name(&Pool::new("p1"), "orders").await.unwrap().unwrap().value.serving(),
        Some(successor),
        "the name passes to the successor once the loss is sealed"
    );
    let route = records.read_named_route(&Cell::new("c1"), "orders").await.unwrap().unwrap().value;
    assert_eq!(
        (route.database, route.generation),
        (successor, rtdb_cell_records::records::RouteGeneration::FIRST),
        "the lost database's route is gone once the loss is sealed, and the successor's is claimed in its pool"
    );
}

fn stated() -> rtdb_cell_records::records::LossStated {
    rtdb_cell_records::records::LossStated {
        holds: rtdb_cell_records::records::LossHolds::NoneKnown, stated_by: "operator.c1.alice".into(), stated_at_millis: 1_000,
    }
}

fn loss_of(lost: Db, successor: Db, statement: &str) -> LifecycleAct {
    LifecycleAct::DeclareLost {
        custody_edep: None, name: name("orders"), db: lost, successor: (name("orders"), successor), expected_version: 4,
        window: Duration::from_secs(60),
        stated: stated(),
        evidence: crate::decide::LossEvidence {
            keepers: vec![1, 2], replaced: Vec::new(), terminated: vec!["i-1".into(), "i-2".into()], statement: statement.into(), confirmed: true,
        },
    }
}

/// The call that sealed the loss stopped before it wrote the name. The successor's timer finishes the loss, and so does a
/// declaration with another statement or another successor, which is refused itself.
#[tokio::test]
async fn a_loss_whose_caller_stopped_after_the_seal_is_finished_by_any_later_caller() {
    let (cell, pool) = (Cell::new("c1"), Pool::new("p1"));
    let (lost, successor, other) = (Db(Uuid::from_u128(72)), Db(Uuid::from_u128(73)), Db(Uuid::from_u128(74)));
    let statement = || rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap();
    let cut = rtdb_cell_records::records::SurvivingCut::at(9, Some(90));
    // Without a cut the successor was disposed of before anybody recorded it. The loss is still recorded as a loss. The
    // successor's timer needs no order: the head and the birth records name everything that it writes.
    for (later, surviving, damaged) in [(None, Some(cut), false), (None, None, false), (None, Some(cut), true),
        (Some((successor, "another statement")), Some(cut), false), (Some((other, "terminated by the operator")), Some(cut), false)]
    {
        let (trace, acts, records, _) = harness((5, 10, Standing::Ended(TerminalDecision::Lost { successor: successor.0, end_position: 10 })));
        *trace.surviving_cut.lock() = surviving;
        records.create_named(&cell, lost, &NamedRecord::new("orders", statement())).await.unwrap();
        records.create_named(&cell, successor, &NamedRecord {
            succeeds: Some(lost), succeeds_at: Some(4), ..NamedRecord::new("orders", statement())
        }).await.unwrap();
        records.bind_name(&cell, &pool, "orders", lost, RouteClaim::Claim).await.unwrap();
        let LifecycleAct::DeclareLost { evidence, window, .. } = loss_of(lost, successor, "terminated by the operator") else { unreachable!() };
        *trace.loss_evidence.lock() = Some(LossOrder {
            name: name("orders"), successor_name: name("orders"), successor, window, custody_edep: None, evidence,
            stated: stated(),
            born: Born { version: 1, lsn: 10, writer_epoch: 1, birth_bytes: Vec::new(), loss_cut: None },
        });

        if damaged {
            *trace.loss_damaged.lock() = true;
            let refused = acts.act(loss_of(lost, successor, "terminated by the operator")).await.unwrap_err();
            assert_eq!(refused.code, rtdb_cell_records::errors::TERMINAL_EVIDENCE_DAMAGED, "nobody can compare the two orders");
        }
        match later {
            None => assert_eq!(acts.end_unbound(successor).await.unwrap(), UnboundEnd::Settled, "an accepted successor never ends as unbound"),
            Some((asked, said)) => {
                let refused = acts.act(loss_of(lost, asked, said)).await.unwrap_err();
                assert_eq!(refused.code, rtdb_cell_records::errors::LOSS_DECIDED, "the call declared nothing itself");
                assert_eq!(refused.retry(), rtdb_value::error::Retry::Never);
            }
        }
        assert_eq!(records.name(&pool, "orders").await.unwrap().unwrap().value.serving(), Some(successor), "{later:?}");
        assert_eq!(records.read_named_route(&cell, "orders").await.unwrap().unwrap().value.database, successor, "{later:?}");
        assert_eq!(
            records.loss_record(&cell, lost).await.unwrap(),
            Some(rtdb_cell_records::records::LossRecord::decided(successor, surviving)), "{later:?}: an order without a cut is completed",
        );
        assert!(trace.births.lock().is_empty(), "nobody births a second successor");
    }
}

/// A repeated create reads the head after the database ended elsewhere, before the ending call wrote the name.
#[tokio::test]
async fn a_repeated_create_frees_the_name_of_a_dropped_database_only() {
    let (cell, pool) = (Cell::new("c1"), Pool::new("p1"));
    let (db, successor) = (Db(Uuid::from_u128(75)), Db(Uuid::from_u128(76)));
    let sealed = TerminalDecision::Sealed { successor: successor.0, capture_digest: [6; 32], end_position: 10, evidence_digest: [7; 32] };
    for (end, serves) in [
        (TerminalDecision::Lost { successor: successor.0, end_position: 10 }, Some(successor)),
        (sealed, Some(db)),
        (TerminalDecision::Dropped { end_position: 10 }, None),
    ] {
        let (trace, acts, records, _) = harness((0, 0, Standing::default()));
        records.create_founder_authority(&acts.cell, db, &acts.pool, rtdb_tx::founder_authority::StaleWorkBound::Undeclared, &founder_control().await).await.unwrap();
        let create = || LifecycleAct::Create {
            statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
            name: name("orders"), db, window: Duration::from_secs(60), custody: rtdb_history::disposal::Custody::Standalone, class: DatabaseClass::Data,
            census: CensusRegister::ungrouped(), custody_edep: None, access: test_birth_access(&acts.cell, "alice"), claim: IdClaim::First,
        };
        acts.act(create()).await.unwrap();
        trace.standing.lock().2 = Standing::Ended(end.clone());

        assert_eq!(acts.act(create()).await.unwrap_err().code, rtdb_cell_records::errors::LIFECYCLE_CONFLICT, "{end:?}");
        assert_eq!(records.name(&pool, "orders").await.unwrap().unwrap().value.serving(), serves, "{end:?}");
        let other = Db(Uuid::from_u128(77));
        assert_eq!(records.require_create_name(&cell, &pool, "orders", other).await.is_ok(), serves.is_none(), "{end:?}");
        if serves == Some(successor) {
            assert_eq!(records.read_named_route(&cell, "orders").await.unwrap().unwrap().value.database, successor);
        }
    }
}

#[tokio::test]
async fn discard_retires_the_unborn_child_once_and_records_the_fence() {
    let (trace, acts, records, _) = harness((0, 0, Standing::default()));
    let child = Db(Uuid::from_u128(80));
    let order = ForkDiscard { reservation: [1; 32], decision: [2; 32] };

    let target = ForkDiscardTarget {
        parent: Db(Uuid::from_u128(79)),
        cut: TerminalCut { position: 0, time_micros: None },
        filtered: false,
        feed_key: Vec::new(),
    };

    let pool = Pool::new("p1");
    let claim = ForkDisposition::Discarding { order, target: target.clone() };
    records.put_fork_disposition(&pool, child, None, &claim).await.unwrap();
    let other = ForkDiscard { decision: [3; 32], ..order };
    assert!(acts.discard_fork(child, other, target.clone()).await.is_err());
    assert!(trace.retired.lock().is_empty());
    assert!(acts.expire_fork(child).await.unwrap());
    let discarded = acts.act(LifecycleAct::DiscardFork { child, order, target: target.clone() }).await.unwrap();
    assert_eq!(discarded, LifecycleOutcome::ForkDiscarded { child, pool: Pool::new("p1"), fence: ForkDiscardFence::Unborn(b"fence".to_vec()) });
    assert_eq!(acts.act(LifecycleAct::DiscardFork { child, order, target }).await.unwrap(), discarded);
    assert_eq!(*trace.retired.lock(), vec![child], "a retry answers the recorded fence");
    assert!(matches!(
        records.fork_disposition(&Pool::new("p1"), child).await.unwrap().unwrap().value,
        ForkDisposition::Discarded { .. }
    ));
}

#[tokio::test]
async fn a_discard_can_fence_an_unborn_child_before_any_preparation() {
    let (trace, acts, records, _) = harness((0, 0, Standing::default()));
    let child = Db(Uuid::from_u128(80));
    let order = ForkDiscard { reservation: [1; 32], decision: [2; 32] };
    let target = ForkDiscardTarget {
        parent: Db(Uuid::from_u128(79)),
        cut: TerminalCut { position: 1, time_micros: Some(5) },
        filtered: true,
        feed_key: Vec::new(),
    };
    let discarded = acts.discard_fork(child, order, target.clone()).await.unwrap();
    assert!(matches!(&discarded, LifecycleOutcome::ForkDiscarded { fence: ForkDiscardFence::Unborn(_), .. }));
    assert_eq!(acts.discard_fork(child, order, target).await.unwrap(), discarded);
    assert_eq!(*trace.retired.lock(), vec![child]);
    assert!(matches!(
        records.fork_disposition(&Pool::new("p1"), child).await.unwrap().unwrap().value,
        ForkDisposition::Discarded { order: recorded, .. } if recorded == order
    ));
}

/// The disposal of an expired fork that was never born deletes its birth record and keeps its disposition.
#[tokio::test]
async fn a_discard_after_the_expiry_writes_no_birth_record() {
    let (trace, acts, records, _) = harness((0, 0, Standing::default()));
    let (cell, pool, child) = (Cell::new("c1"), Pool::new("p1"), Db(Uuid::from_u128(80)));
    records.put_fork_disposition(&pool, child, None, &ForkDisposition::Expired).await.unwrap();
    let target = ForkDiscardTarget {
        parent: Db(Uuid::from_u128(79)),
        cut: TerminalCut { position: 0, time_micros: None },
        filtered: false,
        feed_key: Vec::new(),
    };
    let discard = async |child| acts.discard_fork(child, ForkDiscard { reservation: [1; 32], decision: [2; 32] }, target.clone()).await.unwrap_err().code;
    assert_eq!(discard(child).await, rtdb_cell_records::errors::FORK_DISPOSITION_MOVED, "the expiry has not retired the id yet");
    *trace.fork_spent.lock() = true;
    let forgotten = Db(Uuid::from_u128(81));
    for child in [child, forgotten] {
        assert_eq!(discard(child).await, rtdb_cell_records::errors::FORK_ID_SPENT);
        assert!(records.named(&cell, child).await.unwrap().is_none());
    }
    assert!(records.fork_disposition(&pool, forgotten).await.unwrap().is_none(), "nothing would end a claim of this discard");
    assert!(trace.retired.lock().is_empty());
}

/// The attach chose pool `p2`, and the fork is marked while its head is still in `p1`. No Move takes a marked head and no
/// name reaches the fork, so the mark would stand for good: the attach ends the fork instead.
#[tokio::test]
async fn a_fork_quarantined_before_its_move_is_ended_by_its_attach_or_its_expiry() {
    use rtdb_cell_records::records::{ForkPublication, MoveAuthority};
    use rtdb_cell_records::standing::ReceiptKey;

    let quarantined = Standing::at_birth()
        .step(StandingEvent::RecordQuarantine(Quarantine { evidence_digest: [9; 32], verified_through: None })).unwrap();
    let (cell, from, to) = (Cell::new("c1"), Pool::new("p1"), Pool::new("p2"));
    let child = Db(Uuid::from_u128(81));
    let owner = ReceiptKey { issued_at_millis: 1, principal: "owner".into(), key: "fork".into() };
    let (raised, _watch) = crate::lifecycle::incident::raised::Raised::watch();
    for expired in [false, true] {
        let (trace, acts, records, _) = harness((4, 10, quarantined.clone()));
        let claim = ForkDisposition::Claimed { binding: ForkPublication {
            name: Some("fork".into()), owner: owner.clone(), placement: to.clone(), birth_bytes: Vec::new(), export: None, ceilings: Default::default(),
            audience: rtdb_domain::tenant::TenantSelectors::for_local(
                "c1".to_owned().try_into().unwrap(), "owner", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None,
            ).unwrap(),
        } };
        records.put_fork_disposition(&from, child, None, &claim).await.unwrap();
        let claimed = records.fork_disposition(&from, child).await.unwrap().unwrap();
        assert_eq!(records.name_attach(&cell, &from, child, &claimed).await.unwrap(), rtdb_cell_records::records::AttachName::Taken);
        let moved = LifecycleAct::MovePool { db: child, to_pool: to.clone(), authority: MoveAuthority::PreparedFork(owner.clone()) };
        if expired {
            // Before the attach reserved a pool, it may still publish the fork where it is, as it publishes a marked one there.
            assert!(!acts.expire_fork(child).await.unwrap());
            records.reserve_birth_pool(&cell, &to, child).await.unwrap();
            assert!(acts.expire_fork(child).await.unwrap());
        } else {
            records.reserve_birth_pool(&cell, &to, child).await.unwrap();
            for _ in 0..2 {
                let ended = acts.act(moved.clone()).await.unwrap_err();
                assert_eq!(ended.code, rtdb_cell_records::errors::FORK_DISCARD_SELECTED);
            }
        }
        assert!(trace.standing.lock().2.is_ended());
        assert!(matches!(&*trace.drop_evidence.lock(), Some(DropEvidence::Unbound { .. })));
        assert_eq!(trace.events.lock().iter().filter(|event| event.starts_with("end:")).count(), 1, "a retry ends nothing twice");
        assert!(records.dropped(&from, child).await.unwrap().is_some());
        let lines = raised.take();
        let [line] = lines.as_slice() else { panic!("the fork ends with one incident line: {lines:?}") };
        assert_eq!((&line["db"], &line["evidence"]), (&child.to_string(), &"09".repeat(32)));
    }
}

/// The attempt stopped after it bound the name, or after another caller moved the head. The timer publishes the first one, and
/// a retry of the create tells "born" only once the mark is gone. After an End by the timer the retry gives the name back.
#[tokio::test]
async fn one_of_the_publication_and_the_timer_wins_the_head() {
    let (cell, pool, db) = (Cell::new("c1"), Pool::new("p1"), Db(Uuid::from_u128(83)));
    let create = || LifecycleAct::Create {
        statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
        name: name("orders"), db, window: Duration::from_secs(60), custody: rtdb_history::disposal::Custody::Standalone, class: DatabaseClass::Data,
        census: CensusRegister::ungrouped(), custody_edep: None, access: test_birth_access(&cell, "alice"), claim: IdClaim::First,
    };
    for timer_first in [false, true] {
        let (trace, acts, records, _) = harness((1, 0, Standing::at_birth()));
        records.create_founder_authority(&cell, db, &pool, rtdb_tx::founder_authority::StaleWorkBound::Undeclared, &founder_control().await).await.unwrap();
        if timer_first {
            assert_eq!(acts.end_unbound(db).await.unwrap(), UnboundEnd::Ended);
            assert_eq!(acts.act(create()).await.unwrap_err().code, rtdb_cell_records::errors::LIFECYCLE_CONFLICT);
            assert_eq!(records.name(&pool, "orders").await.unwrap().and_then(|name| name.value.serving()), None, "the name is free");
        } else {
            acts.act(create()).await.unwrap();
            assert_eq!(*trace.standing.lock(), (2, 0, Standing::default()), "one write takes the mark away");
            assert_eq!(acts.end_unbound(db).await.unwrap(), UnboundEnd::Settled);
            records.bind_name(&cell, &pool, "orders", db, RouteClaim::Claim).await.unwrap();
            *trace.standing.lock() = (3, 0, Standing::at_birth());
            assert_eq!(acts.end_unbound(db).await.unwrap(), UnboundEnd::Settled, "a bound name is published, never ended");
            assert!(!trace.standing.lock().2.is_unbound());
        }
    }
}

/// No tenant can name this database, so only the timer that ends unbound databases reaches its mark.
#[tokio::test]
async fn a_quarantined_unnamed_database_is_dropped_by_its_timer() {
    let quarantined = Standing::at_birth()
        .step(StandingEvent::RecordQuarantine(Quarantine { evidence_digest: [9; 32], verified_through: None })).unwrap();
    let (trace, acts, records, _) = harness((4, 10, quarantined));
    let db = Db(Uuid::from_u128(82));
    assert_eq!(acts.end_unbound(db).await.unwrap(), UnboundEnd::Ended);
    assert_eq!(*trace.events.lock(), vec!["cover:v5", "end:v5", "exact:v5", "hygiene"]);
    assert!(matches!(&*trace.drop_evidence.lock(), Some(DropEvidence::Unbound { .. })));
    assert!(records.dropped(&Pool::new("p1"), db).await.unwrap().is_some());
    assert_eq!(acts.end_unbound(db).await.unwrap(), UnboundEnd::Settled, "it ended once");
}

#[tokio::test]
async fn a_history_window_edit_appends_under_the_turn_and_is_refused_once_ended() {
    let (trace, acts, _, residency) = harness((4, 10, Standing::default()));
    let db = Db(Uuid::from_u128(90));
    let edited = acts.act(LifecycleAct::EditHistoryWindow { name: name("orders"), db, window: Duration::from_secs(120) }).await.unwrap();
    assert_eq!(edited, LifecycleOutcome::HistoryWindowEdited { database: db, window_secs: 120 });
    assert_eq!(*trace.windows.lock(), vec![(db, Duration::from_secs(120))]);
    assert_eq!(
        *trace.events.lock(),
        vec!["seat:v5:e1", "exact:v5", "hygiene", "window:120", "cover:v6", "seal:v6", "exact:v6", "hygiene"],
        "a parked database is seated for the edit and parked again through the park plan"
    );
    assert!(residency.get(db).is_none());

    trace.standing.lock().2 = Standing::Ended(TerminalDecision::Dropped { end_position: 11 });
    let refused = acts.act(LifecycleAct::EditHistoryWindow { name: name("orders"), db, window: Duration::from_secs(60) }).await.unwrap_err();
    assert_eq!(refused.code.name, "rtdb.multi/standing-state");
}

#[tokio::test]
async fn a_census_edit_and_restore_point_read_use_the_parked_databases_writer() {
    let (_, acts, _, _) = harness((4, 10, Standing::default()));
    let db = Db(Uuid::from_u128(91));
    let census = acts
        .act(LifecycleAct::EditCensusRegister {
            name: name("orders"),
            db,
            declaration: rtdb_value::census::CensusRegister::ungrouped(),
        })
        .await
        .unwrap();
    assert_eq!(census, LifecycleOutcome::CensusRegisterEdited { database: db });

    let points = acts.restore_points(db).await.unwrap();
    assert_eq!(points.restorable.through_micros, 9);
}

#[tokio::test]
async fn an_act_on_the_writer_of_an_ended_or_suspended_database_seats_nothing() {
    let (trace, acts, _, _) = harness((4, 10, Standing::Ended(TerminalDecision::Dropped { end_position: 10 })));
    let db = Db(Uuid::from_u128(92));
    let ended = acts.act(LifecycleAct::EditCensusRegister { name: name("orders"), db, declaration: CensusRegister::ungrouped() }).await.unwrap_err();
    assert_eq!(ended.code.name, "rtdb.multi/standing-state");
    assert!(trace.events.lock().is_empty());

    let id = SuspensionId { database_id: db.0, writer_epoch: 4, retry_key: b"s".to_vec(), began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
    let (trace, acts, _, _) = harness((4, 10, Standing::default()));
    acts.suspend(db, id).await.unwrap();
    trace.events.lock().clear();
    assert!(acts.restore_points(db).await.is_err(), "a suspended database is seated for erasure only");
    assert!(!trace.events.lock().iter().any(|event| event.starts_with("seat:")));
}

#[tokio::test]
async fn a_wake_seats_at_the_standing_floor_and_reports_the_seat_before_hygiene() {
    let (trace, acts, _, _) = harness((4, 10, Standing::default()));
    let db = Db(Uuid::from_u128(100));
    let woken = acts.wake(db, super::WakeBasis::Ordinary, crate::seat::SeatKind::Serving).await.unwrap();
    assert_eq!(woken, rtdb_cell_membership::outcome::Outcome::Writing { db });
    assert_eq!(*trace.events.lock(), vec!["seat:v5:e1", "exact:v5", "hygiene"]);
    assert_eq!(*trace.derived.lock(), vec![(db, Disposition::Serving)]);
}

/// Another process restores the database while a suspension or a resume waits for the turn. The act then ends that restore
/// and takes the dues of the version it left, not of the one that stood when the act was ordered.
#[tokio::test]
async fn a_restore_during_the_wait_for_the_turn_changes_the_dues_that_an_act_seals() {
    let db = Db(Uuid::from_u128(103));
    let identity = SuspensionId {
        database_id: db.0, writer_epoch: 4, retry_key: b"freeze".to_vec(),
        began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner"),
    };
    let resume = LifecycleAct::Resume {
        db, suspension: lifts(4, b"freeze"), expected_cut: TerminalCut { position: 10, time_micros: None }, order: test_resume_order(1),
    };
    for (act, frozen) in [(LifecycleAct::Suspend { db, identity: identity.clone() }, false), (resume, true)] {
        let (trace, acts, _, residency) = harness((4, 10, Standing::default()));
        if frozen { acts.suspend(db, identity.clone()).await.unwrap(); }
        trace.events.lock().clear();
        trace.derived_at.lock().clear();

        let tenancy = residency.tenancy(db);
        let turn = tenancy.lock_turn().await;
        let mut acting = std::pin::pin!(acts.act(act));
        tokio::select! {
            biased;
            early = &mut acting => panic!("the act ran without the turn: {early:?}"),
            () = tokio::task::yield_now() => {}
        }
        *trace.standing.lock() = (8, 6, Standing::default());
        *trace.pending_restore.lock() = true;
        drop(turn);
        drop(tenancy);

        let answer = acting.await;
        assert!(!*trace.pending_restore.lock());
        if frozen {
            assert_eq!(answer.unwrap_err().code, STANDING_STATE, "the restore ended the suspension");
            assert!(trace.derived_at.lock().is_empty() && trace.events.lock().is_empty());
        } else {
            assert!(matches!(answer.unwrap(), LifecycleOutcome::Suspended { cut, .. } if cut.head_position == 6));
            assert_eq!(*trace.derived_at.lock(), [8], "the dues are those of the version that the seal replaces");
            assert_eq!(*trace.events.lock(), ["cover:v9", "seal:v9", "exact:v9", "hygiene"]);
        }
    }
}

/// The caller that began the restore is gone. A read shows that the head is hidden and ends nothing; a wake, a restore, a
/// suspension, a resume and a drop each settle the restore before they read the head.
#[tokio::test]
async fn an_act_settles_the_restore_another_caller_left() {
    use crate::lifecycle::desk::{LifecycleRead, LifecycleReadAnswer};

    let db = Db(Uuid::from_u128(100));
    let hidden = || {
        let (trace, acts, records, _) = harness((4, 10, Standing::default()));
        *trace.pending_restore.lock() = true;
        (trace, acts, records)
    };

    let (trace, acts, _) = hidden();
    let refused = acts.read(LifecycleRead::Head { db }).await.unwrap_err();
    assert_eq!(refused.code, rtdb_log::errors::REFUSED_BUSY);
    let cut = acts.read(LifecycleRead::RestoreTime { db, as_of_micros: 55 }).await.unwrap();
    assert!(matches!(cut, LifecycleReadAnswer::RestoreTime { .. }), "a restore's time reads the parked base");
    assert!(*trace.pending_restore.lock(), "a read ends no restore");
    let woken = acts.wake(db, super::WakeBasis::Ordinary, crate::seat::SeatKind::Serving).await.unwrap();
    assert_eq!(woken, rtdb_cell_membership::outcome::Outcome::Writing { db });

    let (_, acts, _) = hidden();
    acts.restore(db, restore_to(db, 6, 1)).await.unwrap();

    let identity = SuspensionId {
        database_id: db.0, writer_epoch: 4, retry_key: b"freeze".to_vec(),
        began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner"),
    };
    let (trace, acts, _) = hidden();
    let suspended = acts.act(LifecycleAct::Suspend { db, identity: identity.clone() }).await.unwrap();
    assert!(matches!(suspended, LifecycleOutcome::Suspended { identity: held, .. } if held == identity));
    assert!(!*trace.pending_restore.lock(), "the dues are read from the head that the suspension seals over");

    let (trace, acts, _) = hidden();
    let unsuspended = acts.act(LifecycleAct::Resume {
        db, suspension: lifts(4, b"freeze"), expected_cut: TerminalCut { position: 10, time_micros: None }, order: test_resume_order(1),
    }).await.unwrap_err();
    assert_eq!(unsuspended.code, STANDING_STATE, "a resume answers for the head that the restore left, and not that it is hidden");
    assert!(!*trace.pending_restore.lock());

    let (trace, acts, _) = hidden();
    let read = acts.read(LifecycleRead::Suspension { db }).await.unwrap();
    assert!(matches!(read, LifecycleReadAnswer::Head(Some(_))) && !*trace.pending_restore.lock(), "a suspension is read under no hidden head");
    let (trace, acts, _) = hidden();
    assert_eq!(acts.read(LifecycleRead::ReplayRestore { db, retry_digest: [1; 32] }).await.unwrap(), LifecycleReadAnswer::Restore(None));
    assert!(!*trace.pending_restore.lock());

    let (_, acts, records) = hidden();
    records.bind_name(&Cell::new("c1"), &Pool::new("p1"), "orders", db, RouteClaim::Claim).await.unwrap();
    let record = DropRecord {
        admitted_at_micros: None, unreadable_by_micros: 77, counters: Default::default(), origin: rtdb_cell_records::records::DropOrigin::default(),
        holds: rtdb_cell_records::records::DropHolds::Unbound,
    };
    acts.act(LifecycleAct::Drop { name: name("orders"), db, record, scope: DropScope::Ordinary, lost: None }).await.unwrap();
}

/// The plan of either act reads the parked head under the restore and leaves the restore alone. The act ends it.
#[tokio::test]
async fn a_move_and_a_declared_loss_settle_the_restore_another_caller_left() {
    use crate::lifecycle::desk::{LifecycleRead, LifecycleReadAnswer};

    let (cell, from, to) = (Cell::new("c1"), Pool::new("p1"), Pool::new("p2"));
    let db = Db(Uuid::from_u128(102));
    for moves in [true, false] {
        let (trace, acts, records, _) = harness((4, 10, Standing::default()));
        records.create_named(&cell, db, &NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
        records.bind_name(&cell, &from, "orders", db, RouteClaim::Claim).await.unwrap();
        *trace.pending_restore.lock() = true;
        let LifecycleReadAnswer::Head(Some(basis)) = acts.read(LifecycleRead::Basis { db }).await.unwrap() else { panic!("a head") };
        assert_eq!((basis.version, basis.standing), (4, Standing::default()));
        assert!(*trace.pending_restore.lock(), "a read ends no restore");
        if moves {
            let MoveReservation::Selected(stamp) = records.reserve_route_move(
                &cell, &from, &to, db, RouteGeneration::FIRST, &Relocation::Balance(Uuid::from_u128(63)), MoveAdmission::Order { name: None },
            ).await.unwrap() else { panic!("expected a selected move") };
            acts.act(LifecycleAct::MovePool { db, to_pool: to.clone(), authority: MoveAuthority::Route(stamp) }).await.unwrap();
        } else {
            acts.act(loss_of(db, Db(Uuid::from_u128(103)), "terminated by the operator")).await.unwrap();
        }
        assert!(!*trace.pending_restore.lock());
    }
}

/// A terminal seal and both kinds of fork read the head that a restore hides. Each ends the restore before that.
#[tokio::test]
async fn a_terminal_seal_and_a_fork_settle_the_restore_another_caller_left() {
    use rtdb_history::lineage::{Audience, AudienceSeed, BirthStatement};

    let (db, child) = (Db(Uuid::from_u128(106)), Db(Uuid::from_u128(107)));
    let statement = BirthStatement::new([0x5a; 32]).unwrap();
    let hidden = async || {
        let (trace, acts, records, _) = harness((4, 10, Standing::default()));
        records.create_named(acts.cell(), db, &NamedRecord::new("orders", statement)).await.unwrap();
        *trace.pending_restore.lock() = true;
        (trace, acts)
    };

    let (trace, acts) = hidden().await;
    let sealed = acts.seal_terminal(db, terminal_evidence(db)).await.unwrap();
    assert!(matches!(sealed, LifecycleOutcome::TerminalSealed { database, .. } if database == db));
    assert!(!*trace.pending_restore.lock());

    let (trace, acts) = hidden().await;
    acts.act(LifecycleAct::Fork {
        custody_edep: None, child: name("orders-fork"), db: child, parent: db, cut_position: 6, filter: None, window: None,
    }).await.unwrap();
    assert!(!*trace.pending_restore.lock() && trace.births.lock().iter().any(|(born, _)| *born == child));

    let (trace, acts) = hidden().await;
    *trace.lost_restore_keepers.lock() = vec![8, 9];
    let prepared = || super::PreparedFork {
        reservation: [3; 32],
        retry_digest: [1; 32],
        custody_edep: None, parent: db, cut: TerminalCut { position: 6, time_micros: None }, evidence: Vec::new(), filter: None,
        feed_key: b"orders".to_vec(), admitted: statement.admitting(Audience::Closed), seed: AudienceSeed::new([0x5c; 32]), window: None, expires_at: 1,
        purpose: super::ForkPurpose::Branch,
    };
    acts.prepare_fork(child, prepared()).await.unwrap_err();
    assert!(*trace.pending_restore.lock() && trace.births.lock().is_empty(), "no fork is taken from a head that cannot be read");
}

/// Nobody can finish a committed restore over a lost erase entry. Every act is refused and leaves it, and a Drop ends the
/// database under it. A repeated Drop finds its own End.
#[tokio::test]
async fn a_drop_ends_a_database_under_a_restore_that_a_lost_erase_entry_keeps_from_finishing() {
    let db = Db(Uuid::from_u128(108));
    let (trace, acts, records, _) = harness((4, 10, Standing::default()));
    records.create_named(acts.cell(), db, &NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    records.bind_name(acts.cell(), &Pool::new("p1"), "orders", db, RouteClaim::Claim).await.unwrap();
    *trace.pending_restore.lock() = true;
    *trace.lost_erase_entry.lock() = true;
    let refused = acts.wake(db, super::WakeBasis::Ordinary, crate::seat::SeatKind::Serving).await.unwrap_err();
    assert_eq!(refused.code, rtdb_erase_ledger::errors::ERASE_LEDGER);
    assert!(*trace.pending_restore.lock());

    let record = rtdb_cell_records::records::DropRecord {
        admitted_at_micros: None, unreadable_by_micros: 77, counters: Default::default(), origin: rtdb_cell_records::records::DropOrigin::default(),
        holds: rtdb_cell_records::records::DropHolds::Unbound,
    };
    let order = async || acts.drop_database(db, &name("orders"), record.clone(), crate::lifecycle::desk::DropScope::Ordinary, None).await;
    let dropped = order().await.unwrap();
    assert!(matches!(dropped, LifecycleOutcome::Dropped { database, end_position: 10, .. } if database == db));
    assert!(!*trace.pending_restore.lock() && trace.standing.lock().2.is_ended());
    assert_eq!(order().await.unwrap(), dropped);
}

/// A stamp whose segment lost its keepers ends with its database only when the order carries evidence that names them. A
/// read that proves nothing leaves the settlement's own refusal, and changes nothing.
#[tokio::test]
async fn a_drop_ends_a_database_under_a_stamp_only_with_evidence_of_its_lost_keepers() {
    let db = Db(Uuid::from_u128(109));
    let (trace, acts, records, _) = harness((4, 10, Standing::default()));
    records.create_named(acts.cell(), db, &NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    records.bind_name(acts.cell(), &Pool::new("p1"), "orders", db, RouteClaim::Claim).await.unwrap();
    *trace.pending_restore.lock() = true;
    *trace.lost_restore_keepers.lock() = vec![1, 2];
    let record = rtdb_cell_records::records::DropRecord {
        admitted_at_micros: None, unreadable_by_micros: 77, counters: Default::default(), origin: rtdb_cell_records::records::DropOrigin::default(),
        holds: rtdb_cell_records::records::DropHolds::Unbound,
    };
    let order = async |keepers: Option<Vec<u128>>| {
        let lost = keepers.map(|keepers| crate::decide::LossEvidence {
            keepers, replaced: Vec::new(), terminated: vec!["i-1".into(), "i-2".into()], statement: "terminated by the operator".into(), confirmed: true,
        });
        acts.drop_database(db, &name("orders"), record.clone(), crate::lifecycle::desk::DropScope::Ordinary, lost).await
    };
    let settlement = order(None).await.unwrap_err();
    assert_eq!(settlement.code, UNAVAILABLE);
    assert_eq!(order(Some(vec![8, 9])).await.unwrap_err().code, rtdb_cell_records::errors::LOSS_EVIDENCE);
    *trace.receipt_refusal.lock() = Some(Anomaly::from_code(rtdb_blob::error::REMOTE, "the store does not answer"));
    let unproven = order(Some(vec![1, 2])).await.unwrap_err();
    assert_eq!(unproven.code, settlement.code);
    let told = unproven.message.unwrap();
    assert!(told.starts_with(settlement.message.as_deref().unwrap()) && told.ends_with("the store does not answer"), "{told}");
    assert!(*trace.pending_restore.lock() && !trace.standing.lock().2.is_ended());

    *trace.receipt_refusal.lock() = None;
    let dropped = order(Some(vec![1, 2])).await.unwrap();
    assert!(matches!(dropped, LifecycleOutcome::Dropped { database, end_position: 10, .. } if database == db));
    assert_eq!(order(None).await.unwrap(), dropped, "a repeat finds its own End and needs no evidence");
}

/// A receipt or an entry that nobody can read now, and maybe never, keeps the database only until its owner gives the owed
/// counters up.
#[tokio::test]
async fn the_statement_ends_a_database_under_a_restore_that_cannot_be_judged() {
    let db = Db(Uuid::from_u128(110));
    let (trace, acts, records, _) = harness((4, 10, Standing::default()));
    records.create_named(acts.cell(), db, &NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    records.bind_name(acts.cell(), &Pool::new("p1"), "orders", db, RouteClaim::Claim).await.unwrap();
    *trace.pending_restore.lock() = true;
    *trace.receipt_refusal.lock() = Some(Anomaly::from_code(rtdb_blob::error::KEY_HOME_DAMAGED, "nobody can repair the key home"));
    let order = async |abandoned| {
        let record = rtdb_cell_records::records::DropRecord {
            admitted_at_micros: None, unreadable_by_micros: 77, counters: rtdb_cell_records::records::DropCounters::ordered(abandoned),
            origin: rtdb_cell_records::records::DropOrigin::default(), holds: rtdb_cell_records::records::DropHolds::Unbound,
        };
        acts.drop_database(db, &name("orders"), record, crate::lifecycle::desk::DropScope::Ordinary, None).await
    };
    order(false).await.unwrap_err();
    assert!(*trace.pending_restore.lock() && !trace.standing.lock().2.is_ended());
    let dropped = order(true).await.unwrap();
    assert!(matches!(dropped, LifecycleOutcome::Dropped { database, end_position: 10, .. } if database == db));
}

/// The ledgers and the receipt are whole, and the root that the restore starts from is damaged. An outage says nothing, whatever
/// the order states.
#[tokio::test]
async fn the_statement_ends_a_database_under_a_restore_over_a_damaged_root() {
    let db = Db(Uuid::from_u128(111));
    let (trace, acts, records, _) = harness((4, 10, Standing::default()));
    records.create_named(acts.cell(), db, &NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    records.bind_name(acts.cell(), &Pool::new("p1"), "orders", db, RouteClaim::Claim).await.unwrap();
    *trace.pending_restore.lock() = true;
    let order = async |abandoned| {
        let record = rtdb_cell_records::records::DropRecord {
            admitted_at_micros: None, unreadable_by_micros: 77, counters: rtdb_cell_records::records::DropCounters::ordered(abandoned),
            origin: rtdb_cell_records::records::DropOrigin::default(), holds: rtdb_cell_records::records::DropHolds::Unbound,
        };
        acts.drop_database(db, &name("orders"), record, crate::lifecycle::desk::DropScope::Ordinary, None).await
    };
    for (cause, abandoned) in [
        (rtdb_blob::error::REMOTE, true), (rtdb_writer::errors::RESTORE_EVIDENCE, true), (rtdb_blob::error::CORRUPT_UNIT, false),
    ] {
        *trace.unfinished_by.lock() = Some(Anomaly::from_code(cause.clone(), "unfinished"));
        assert_eq!(order(abandoned).await.unwrap_err().code, cause);
        assert!(*trace.pending_restore.lock() && !trace.standing.lock().2.is_ended());
    }
    let dropped = order(true).await.unwrap();
    assert!(matches!(dropped, LifecycleOutcome::Dropped { database, end_position: 10, .. } if database == db));
}

/// The restore's own segment lost its keepers, so no act can end the restore. Only a declaration whose evidence names that
/// segment gives it up, and it declares nothing: no successor is born, and the database wakes from the head under it.
#[tokio::test]
async fn a_declared_loss_gives_up_a_restore_whose_own_keepers_are_lost_and_declares_nothing() {
    let (cell, pool) = (Cell::new("c1"), Pool::new("p1"));
    let (db, successor) = (Db(Uuid::from_u128(104)), Db(Uuid::from_u128(105)));
    let (trace, acts, records, _) = harness((4, 10, Standing::default()));
    records.create_named(&cell, db, &NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    records.bind_name(&cell, &pool, "orders", db, RouteClaim::Claim).await.unwrap();
    *trace.pending_restore.lock() = true;
    *trace.lost_restore_keepers.lock() = vec![8, 9];
    acts.wake(db, super::WakeBasis::Ordinary, crate::seat::SeatKind::Serving).await.unwrap_err();

    let refused = acts.act(loss_of(db, successor, "terminated by the operator")).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_records::errors::LOSS_EVIDENCE);
    assert!(*trace.pending_restore.lock(), "evidence of another segment gives up nothing");

    *trace.lost_restore_keepers.lock() = vec![1, 2];
    let refused = acts.act(loss_of(db, successor, "terminated by the operator")).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_records::errors::LOSS_REFUTED);
    assert!(!*trace.pending_restore.lock() && trace.births.lock().is_empty());
    let woken = acts.wake(db, super::WakeBasis::Ordinary, crate::seat::SeatKind::Serving).await.unwrap();
    assert_eq!(woken, rtdb_cell_membership::outcome::Outcome::Writing { db });
}

#[tokio::test]
async fn recovery_rotation_seats_the_selected_cold_version_and_completes_the_park() {
    let (trace, acts, _, _) = harness((4, 10, Standing::default()));
    let db = Db(Uuid::from_u128(100));
    acts.refresh_park_recovery(db, 4).await.unwrap();
    let expected = vec!["seat:v5:e1", "exact:v5", "cover:v6", "seal:v6", "exact:v6", "hygiene"];
    assert_eq!(*trace.events.lock(), expected);
    assert_eq!(acts.refresh_park_recovery(db, 4).await.unwrap_err().code, rtdb_log::errors::HEAD_MOVED);
    assert_eq!(*trace.events.lock(), expected);
}

fn absence_of(version: u64, writer: logkeeper_contract::KeyDigest) -> super::WakeBasis {
    let db = logkeeper_contract::DbRef {
        cell: logkeeper_contract::CellId::new("c1").unwrap(),
        pool: logkeeper_contract::PoolId::new(
            logkeeper_contract::DomainId::new("d1").unwrap(), logkeeper_contract::PoolName::new("p1").unwrap(),
        ),
        db: logkeeper_contract::DbId(101),
    };
    let subject = rtdb_cell_membership::membership::HotWriter::named(
        db, version, logkeeper_contract::SegmentId(9), writer, rtdb_store::register::NodeId::new("writer-node"),
    );
    super::WakeBasis::Absent(rtdb_cell_membership::membership::WriterAbsence::certified_miss(subject, 0))
}

#[tokio::test]
async fn a_wake_of_a_head_another_node_writes_redirects_unless_the_exact_writer_is_absent() {
    let (trace, acts, _, _) = harness((4, 10, Standing::default()));
    let db = Db(Uuid::from_u128(101));
    let other = logkeeper_contract::KeyDigest::from([7; 32]);
    *trace.place.lock() = Some(Place::Writer(other));
    let redirected = acts.wake(db, super::WakeBasis::Ordinary, crate::seat::SeatKind::Serving).await.unwrap();
    assert_eq!(redirected, rtdb_cell_membership::outcome::Outcome::Redirect { writer: other });
    let reevaluated = acts.wake(db, super::WakeBasis::Reevaluate, crate::seat::SeatKind::Serving).await.unwrap();
    assert_eq!(reevaluated, rtdb_cell_membership::outcome::Outcome::Redirect { writer: other });
    assert!(trace.events.lock().is_empty(), "a redirect seals nothing");

    let taken = acts.wake(db, absence_of(4, other), crate::seat::SeatKind::Serving).await.unwrap();
    assert_eq!(taken, rtdb_cell_membership::outcome::Outcome::Writing { db });
    assert_eq!(*trace.events.lock(), vec!["seat:v5:e1", "exact:v5", "hygiene"]);
}

#[tokio::test]
async fn a_wake_without_a_head_is_gone_only_without_the_birth_record() {
    let (trace, acts, records, _) = harness((4, 10, Standing::default()));
    let (cell, db) = (acts.cell().clone(), Db(Uuid::from_u128(101)));
    *trace.headless.lock() = true;
    let born = rtdb_cell_records::records::NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap());
    records.create_named(&cell, db, &born).await.unwrap();
    let refused = acts.wake(db, super::WakeBasis::Ordinary, crate::seat::SeatKind::Serving).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_records::errors::DATABASE_UNDER_WAY);
    records.forget_named(&cell, db).await.unwrap();
    let woken = acts.wake(db, super::WakeBasis::Ordinary, crate::seat::SeatKind::Serving).await.unwrap();
    assert_eq!(woken, rtdb_cell_membership::outcome::Outcome::Gone);
    assert!(trace.events.lock().is_empty(), "there is no head to seal");
}

#[tokio::test]
async fn an_absence_of_another_predecessor_or_writer_seals_nothing() {
    let (trace, acts, _, _) = harness((4, 10, Standing::default()));
    let db = Db(Uuid::from_u128(101));
    let other = logkeeper_contract::KeyDigest::from([7; 32]);
    *trace.place.lock() = Some(Place::Writer(other));
    for stale in [absence_of(3, other), absence_of(4, [8; 32])] {
        let answer = acts.wake(db, stale, crate::seat::SeatKind::Serving).await.unwrap();
        assert_eq!(answer, rtdb_cell_membership::outcome::Outcome::Redirect { writer: other });
    }
    assert!(trace.events.lock().is_empty(), "an absence of a different head nominates no fence");
}

#[tokio::test]
async fn a_suspended_database_wakes_only_for_erasure() {
    let (trace, acts, _, _) = harness((4, 10, Standing::default()));
    let db = Db(Uuid::from_u128(102));
    let id = SuspensionId { database_id: db.0, writer_epoch: 4, retry_key: b"k".to_vec(), began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
    acts.suspend(db, id).await.unwrap();
    trace.events.lock().clear();

    let refused = acts.wake(db, super::WakeBasis::Ordinary, crate::seat::SeatKind::Serving).await.unwrap_err();
    assert_eq!(refused.code.name, rtdb_value::error::SUSPENDED);
    assert!(trace.events.lock().is_empty(), "a refused wake seals nothing");

    acts.wake(db, super::WakeBasis::Ordinary, crate::seat::SeatKind::Erasure).await.unwrap();
    assert_eq!(*trace.events.lock(), vec!["seat:v6:e1", "exact:v6", "hygiene"]);
    assert_eq!(trace.derived.lock().last(), Some(&(db, Disposition::Parked)));
}

/// N-Q: a restarted node wakes its own `Hot` head, which no writer here holds, and its seal is refused `NotSilent`
/// while its predecessor process's last append is within `q`. The wake waits out the keepers' report under the turn
/// and seals again. A duplicate process that keeps speaking is answered `rtdb.multi/writer-not-silent` after
/// [`crate::decide::SILENCE_WAITS`] full waits. Neither is a redirect to this node.
#[tokio::test(start_paused = true)]
async fn a_self_wake_refused_not_silent_waits_seals_again_and_never_redirects_to_itself() {
    let (trace, acts, _, _) = harness((4, 10, Standing::default()));
    let db = Db(Uuid::from_u128(105));
    *trace.place.lock() = Some(Place::Here);
    *trace.not_silent_seats.lock() = vec![700];
    let started = tokio::time::Instant::now();
    let woken = acts.wake(db, super::WakeBasis::Ordinary, crate::seat::SeatKind::Serving).await.unwrap();
    assert_eq!(woken, rtdb_cell_membership::outcome::Outcome::Writing { db });
    assert!(started.elapsed() >= logkeeper_contract::fence_retry_after(700), "the wake waited out the keepers' report");
    assert_eq!(*trace.events.lock(), vec!["not-silent:700", "seat:v5:e1", "exact:v5", "hygiene"]);

    let (trace, acts, _, _) = harness((4, 10, Standing::default()));
    *trace.place.lock() = Some(Place::Here);
    *trace.not_silent_seats.lock() = vec![900; crate::decide::SILENCE_WAITS + 1];
    let refused = acts.wake(db, super::WakeBasis::Ordinary, crate::seat::SeatKind::Serving).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_records::errors::WRITER_NOT_SILENT);
    assert_eq!(refused.retry_after(), Some(logkeeper_contract::fence_retry_after(900)));
    assert_eq!(trace.events.lock().len(), crate::decide::SILENCE_WAITS + 1, "each wait is followed by one seal, then the answer");
    assert!(trace.events.lock().iter().all(|event| event == "not-silent:900"), "nothing was seated");
}

#[tokio::test]
async fn a_wake_whose_seat_report_fails_releases_the_writer_it_seated() {
    let (trace, acts, _, _) = harness((4, 10, Standing::default()));
    let db = Db(Uuid::from_u128(103));
    *trace.fail_next_exact_report.lock() = true;
    acts.wake(db, super::WakeBasis::Ordinary, crate::seat::SeatKind::Serving).await.unwrap_err();
    assert_eq!(*trace.events.lock(), vec!["seat:v5:e1", "exact-failed:v5", "release"]);
}

#[tokio::test]
async fn a_handoff_seals_only_the_pinned_head_and_refuses_a_moved_predecessor() {
    let (trace, acts, _, _) = harness((4, 10, Standing::default()));
    let db = Db(Uuid::from_u128(104));
    let last_writer = logkeeper_contract::KeyDigest::from([9; 32]);
    *trace.place.lock() = Some(Place::Writer(last_writer));

    let moved_on = acts.handoff(db, Handed { version: 3, last_writer }).await.unwrap_err();
    assert_eq!(moved_on.code, rtdb_log::errors::HEAD_MOVED);
    assert!(trace.events.lock().is_empty());

    let sealed = acts.handoff(db, Handed { version: 4, last_writer }).await.unwrap();
    assert_eq!(sealed, rtdb_cell_membership::outcome::Outcome::Writing { db });
    assert_eq!(*trace.events.lock(), vec!["seat:v5:e1", "exact:v5", "hygiene"]);
}

#[tokio::test]
async fn reads_answer_from_the_committed_head_and_a_suspended_database_resolves_no_restore_time() {
    use crate::lifecycle::desk::{LifecycleRead, LifecycleReadAnswer};
    let (trace, acts, _, _) = harness((4, 10, Standing::default()));
    let db = Db(Uuid::from_u128(110));
    *trace.epoch.lock() = 3;

    let LifecycleReadAnswer::Head(Some(view)) = acts.read(LifecycleRead::Head { db }).await.unwrap() else {
        panic!("a born database answers its head");
    };
    assert_eq!((view.version, view.position.0, view.writer_epoch, view.standing), (4, 10, 3, Standing::default()));
    assert_eq!(acts.read(LifecycleRead::fork_time()).await.unwrap(), LifecycleReadAnswer::ForkTime {
        lo_micros: 100,
        hi_micros: 200,
        policy_floor: rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT,
        effective_bounds: rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT,
    });
    assert_eq!(acts.read(LifecycleRead::ForkBirth { child: db, log_cut: None }).await.unwrap(), LifecycleReadAnswer::ForkBirth(None));
    assert_eq!(acts.read(LifecycleRead::LostErases { db }).await.unwrap(), LifecycleReadAnswer::LostErases(Default::default()));
    assert_eq!(
        acts.read(LifecycleRead::RestoreTime { db, as_of_micros: 55 }).await.unwrap(),
        LifecycleReadAnswer::RestoreTime { writer_epoch: 3, cut: TerminalCut { position: 7, time_micros: Some(55) } }
    );
    *trace.restore_frontier.lock() = Some(Version(50));
    assert_eq!(acts.read(LifecycleRead::ForkPoint { db }).await.unwrap(), LifecycleReadAnswer::ForkPoint(Some(Version(50))),
        "the version of a reader at the head, and not the log position 10 of the register");
    assert_eq!(*trace.events.lock(), vec!["restore-time:55"], "a read seals and reports nothing");

    let id = SuspensionId { database_id: db.0, writer_epoch: 4, retry_key: b"read".to_vec(), began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
    acts.suspend(db, id).await.unwrap();
    trace.events.lock().clear();
    assert!(acts.read(LifecycleRead::RestoreTime { db, as_of_micros: 55 }).await.is_ok(), "a restore can name the suspension");
}

#[tokio::test]
async fn a_roll_runs_under_the_turn() {
    let (trace, acts, _, _) = harness((4, 10, Standing::default()));
    assert!(matches!(acts.roll(Db(Uuid::from_u128(105)), crate::lifecycle::seats::no_reopening()).await, Ok(Rolled::Kept)));
    assert_eq!(*trace.events.lock(), vec!["roll"]);
}

#[tokio::test(start_paused = true)]
async fn a_move_that_reaches_its_cutoff_waiting_for_the_turn_does_not_fence() {
    use rtdb_cell_membership::dispatch::DispatchBudget;
    use crate::lifecycle::dispatch_unavailable;

    let (trace, acts, _, residency) = harness((4, 10, Standing::default()));
    let db = Db(Uuid::from_u128(105));
    let tenancy = residency.tenancy(db);
    let held = tenancy.lock_turn().await;
    let delay = Duration::from_secs(1);
    let budget = &DispatchBudget::within(&rtdb_effects::system::monotonic(), delay);
    let moving = acts.move_writer(db, budget);
    tokio::pin!(moving);
    assert!(futures::poll!(&mut moving).is_pending());

    tokio::time::advance(delay).await;
    drop(held);
    assert_eq!(moving.await.unwrap_err().code, dispatch_unavailable().code);
    assert!(trace.events.lock().is_empty());

    acts.move_writer(db, &DispatchBudget::standard(&rtdb_effects::system::monotonic())).await.unwrap();
    assert_eq!(*trace.events.lock(), vec!["fence-for-move"]);
}

#[tokio::test]
async fn stale_park_seat_and_roll_seat_leave_replacement_seat_untouched_across_same_node_return() {
    use rtdb_cell_membership::dispatch::DispatchBudget;
    use rtdb_value::timestamp::Timestamp;
    use rtdb_writer::SeatGrant;
    use crate::{
        residency::{Opened, Seated, TenancyState},
        seat::{Seat, SeatKind},
        test_support::hosted_cell::HostedCell,
    };

    let (trace, acts, _, residency) = harness((4, 10, Standing::default()));
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = Uuid::from_u128(109);
    let db = Db(id);
    cell.create(id).await;
    let old_seat = Arc::new(Seat::new(cell.reader(id).await));
    let new_seat = Arc::new(Seat::new(cell.reader(id).await));

    let tenancy = residency.tenancy(db);
    tenancy.swap_state(TenancyState::Held(Seated {
        tenure: crate::lifecycle::tenure::Tenure::fixture(7),
        grant: SeatGrant::Serving { retired_through: 0 },
        seat: Arc::clone(&old_seat),
        opened: Opened { feed_key: Vec::new(), rolled: false },
        kind: SeatKind::Serving,
    }));
    // Simulate A -> B -> A replacement: the node now holds a brand-new Seat at epoch 9.
    tenancy.swap_state(TenancyState::Held(Seated {
        tenure: crate::lifecycle::tenure::Tenure::fixture(9),
        grant: SeatGrant::Serving { retired_through: 0 },
        seat: Arc::clone(&new_seat),
        opened: Opened { feed_key: Vec::new(), rolled: false },
        kind: SeatKind::Serving,
    }));

    // Delayed idle park and chore roll from epoch 7's `old_seat` must be no-ops and leave epoch 9 untouched.
    assert!(acts.park_seat(db, &old_seat).await.unwrap().is_none());
    assert!(matches!(
        acts.roll_seat(db, &old_seat, crate::lifecycle::seats::no_reopening()).await,
        Ok(Rolled::Kept)
    ));
    assert!(trace.events.lock().is_empty());
    assert!(tenancy.held().is_some_and(|seated| seated.writer_epoch() == 9 && Arc::ptr_eq(&seated.seat, &new_seat)));

    // Only a matching `new_seat` executes `roll_seat`, and `move_writer_for` forwards its exact tenure target.
    assert!(matches!(
        acts.roll_seat(db, &new_seat, crate::lifecycle::seats::no_reopening()).await,
        Ok(Rolled::Kept)
    ));
    acts.move_writer_for(
        db,
        MoveFenceTarget::ExpectedTenure { writer_epoch: 9, segment: logkeeper_contract::SegmentId(99) },
        &DispatchBudget::standard(&rtdb_effects::system::monotonic()),
    ).await.unwrap();
    assert_eq!(*trace.events.lock(), vec!["roll", "fence-for-move:e9"]);
}

/// A wake has given its turn back after the seat and has not opened the serving region yet. The tick comes in between, first
/// with a list from before the wake. Only once the wake is gone does the tick park the writer.
#[tokio::test]
async fn the_tick_parks_no_writer_between_its_seat_and_its_serving_region() {
    use rtdb_value::timestamp::Timestamp;
    use crate::{
        residency::{Opened, Seated, TenancyState},
        seat::{Seat, SeatKind},
        test_support::hosted_cell::HostedCell,
    };

    let (trace, acts, _, residency) = harness((4, 10, Standing::default()));
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let db = Db(Uuid::from_u128(110));
    cell.create(db.0).await;
    let seat = Arc::new(Seat::new(cell.reader(db.0).await));

    let wake = residency.tenancy(db);
    {
        let turn = wake.lock_turn().await;
        let mut tick = std::pin::pin!(acts.park_left(db));
        assert!(futures::poll!(&mut tick).is_pending(), "the tick waits for the turn of the wake");
        wake.swap_state(TenancyState::Held(Seated {
            tenure: crate::lifecycle::tenure::Tenure::fixture(4),
            grant: rtdb_writer::SeatGrant::Serving { retired_through: 0 },
            seat: Arc::clone(&seat),
            opened: Opened { feed_key: Vec::new(), rolled: false },
            kind: SeatKind::Serving,
        }));
        drop(turn);
        tick.await.unwrap();
    }
    assert!(residency.left().is_empty());
    assert!(trace.events.lock().is_empty(), "nothing was parked");
    assert!(wake.held().is_some_and(|seated| Arc::ptr_eq(&seated.seat, &seat)));

    drop(wake);
    assert_eq!(residency.left(), [db]);
    acts.park_left(db).await.unwrap();
    assert!(trace.events.lock().iter().any(|event| event.starts_with("seal:")));
    assert!(residency.get(db).is_none(), "the place is free");
}

#[test]
fn a_fork_that_left_its_reservation_pool_settles_its_expiry_there() {
    use rtdb_cell_records::records::Departure;
    use super::terminal::left_this_pool;

    let coded = |code| Anomaly::from_code(code, "refused");
    assert!(left_this_pool(&coded(rtdb_log::errors::MOVING)));
    assert!(left_this_pool(&coded(rtdb_cell_records::errors::MOVE_IN_FLIGHT)), "its route does not stand yet");
    assert!(left_this_pool(&coded(rtdb_database::errors::DATABASE_NOT_HELD)), "its attach published no move");
    assert!(left_this_pool(&Departure::Gone.refusal()));
    assert!(!left_this_pool(&coded(UNAVAILABLE)), "an unreadable head proves nothing");
}
