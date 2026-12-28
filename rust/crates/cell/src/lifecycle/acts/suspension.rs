//! Suspends and resumes a database at the selected writer epoch.

#[path = "suspension_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod suspension_w50_step;

use rtdb_value::error::public;
use std::convert::Infallible;

use rtdb_cell_records::outcome::Outcome;
use rtdb_effects::plan::drive;
use rtdb_storage_encoding::counter::next_u64;
use rtdb_value::error::{HeldSuspension, MovedHead};

use super::*;
use super::pending_resume::{Left, Withdrawal, left, withdrawal};
use super::resume_run::{self, Act, Found, Told, Unfinished};
use super::suspend_run;
use super::verbs::require_live;
use crate::seat::SeatKind;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod suspension_step;
use suspension_step::ReceiptTells;

impl LifecycleActs {
    /// Amendment 8 suspension act: transitions `Standing` -> `Suspending` -> `Suspended`, releases
    /// any held seat/writer so the suspended database holds NO idle seat, and brackets the park
    /// seal with cover and exact reports.
    ///
    /// It freezes a serving database and a parked one. A restore or a Resume that another caller left is settled first, and the
    /// dues are those of the version that the seal replaces, because both change the head. A Resume that cannot be finished is
    /// withdrawn, and this order takes over the suspension that it had selected ([`withdrawal`]). A database that
    /// no writer has opened yet is seated once, because its suspension keeps the seal of a batch and it has none.
    ///
    /// Control's freeze for a fence rebuild may find the suspension of another caller. It relies on that one from then on,
    /// before its refusal tells it the fence, so a caller that keeps resuming cannot keep the rebuild from its end.
    pub async fn suspend(
        &self,
        db: Db,
        identity: SuspensionId,
    ) -> Result<LifecycleOutcome> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        self.settle_or_withdraw(db, &tenancy, Some(&identity)).await?;
        let (version, _, current) = self.heads.read_standing(db).await?;
        require_live(db, &current)?;
        if let Standing::Live { service: Service::Suspended { identity: held, fence: cut, fence_sealed, .. }, .. } = &current
            && held == &identity
        {
            return Ok(LifecycleOutcome::Suspended { identity, cut: *cut, sealed: self.heads.kept_seal(db, *fence_sealed).await? });
        }
        self.refuse_beside_another(db, version, &current, &identity).await?;
        current.require_not_resuming()?;
        self.retain_completed_resume(db, &current).await?;
        let (tenancy, order) = (&tenancy, &identity);
        let port = |act| async move {
            Ok::<_, Infallible>(self.suspend_act(db, tenancy, order, act).await.unwrap_or_else(suspend_run::Told::Failed))
        };
        let Ok(end) = drive(suspend_run::begin(version), port).await;
        match end {
            Ok((cut, sealed)) => Ok(LifecycleOutcome::Suspended { identity, cut, sealed: self.heads.kept_seal(db, sealed).await? }),
            Err(unfinished) => Err(suspend_unfinished(db, unfinished)),
        }
    }

    /// Refuses the Suspend of `identity` where another suspension stands. The one of `identity` itself was answered before.
    async fn refuse_beside_another(&self, db: Db, version: u64, current: &Standing, identity: &SuspensionId) -> Result<()> {
        if let Standing::Live { service: Service::Suspended { identity: held, fence, retired_through, .. }, .. } = current {
            // An erase under the suspension and a Resume that was withdrawn retire later epochs, and the suspension stands.
            if suspension_step::is_outlived(identity.writer_epoch, *retired_through, held.writer_epoch) {
                return Err(rtdb_writer::retired_suspension(
                    db, identity.writer_epoch, held.writer_epoch, self.pool.as_str(), self.cell.as_str(),
                ));
            }
            let next_version = next_u64(version, || rtdb_log::log_error(logkeeper_proto::Cause::Exhausted))?;
            if let Some(next_standing) = current.relied_on_by(identity.began_by.freeze(), next_version)? {
                // It binds the suspension that stands and does not make this one.
                crate::lifecycle::aside(
                    self.heads.apply_seal(db, SealOp::CommitStanding { expected_version: version, next_standing })).await?;
            }
            return Err(held.refusal(fence, &self.pool, &self.cell));
        }
        Ok(())
    }

    /// Carries out one act of the Suspend of `identity`. An error says nothing of whether a write landed.
    async fn suspend_act(
        &self, db: Db, tenancy: &Tenancy, identity: &SuspensionId, act: suspend_run::Act,
    ) -> Result<suspend_run::Told<(SuspensionCut, Option<EvidenceDigest>), Anomaly>> {
        use suspend_run::{Act, Told};
        Ok(match act {
            Act::Sign { at } => Told::Signed { version: self.sign_birth(db, tenancy, at).await? },
            Act::Park { over } => {
                let successor = next_u64(over, || rtdb_log::log_error(logkeeper_proto::Cause::Exhausted))?;
                let plan = SealPlan::for_park(
                    self.heads.derive(db, Disposition::Parked).await?,
                    SealOp::Suspend { expected_version: over, identity: identity.clone() },
                    successor,
                );
                match self.execute_seal_plan_locked(db, tenancy, plan, Vec::new()).await? {
                    SealOutcome::Sealed { .. } => Told::Parked,
                    SealOutcome::Equivocated(_) => return Err(Anomaly::from_code(rtdb_writer::errors::WRITER_QUARANTINED, "Writer equivocated during suspend; database quarantined")),
                }
            }
            Act::Read => {
                let (_, _, standing) = self.heads.read_standing(db).await?;
                Told::Seen(match standing {
                    Standing::Live { service: Service::Suspended { identity: held, fence: cut, fence_sealed: sealed, .. }, .. }
                        if held == *identity => Some((cut, sealed)),
                    _ => None,
                })
            }
            Act::GiveUp => {
                self.give_up_signer(db, tenancy).await;
                Told::GivenUp
            }
        })
    }

    /// Seats `db` once if no writer has opened it yet, so that its first writer signs the birth record: until then no batch of
    /// its own holds its version, and no act can keep the seal of one. It answers the version of the head that stands then, and
    /// `version` where a writer had opened the database before. The caller holds the turn, and it parks the writer that this
    /// seats, or gives it up ([`Self::give_up_signer`]).
    pub(super) async fn sign_birth(&self, db: Db, tenancy: &Tenancy, version: u64) -> Result<u64> {
        if !self.heads.is_unopened(db).await? { return Ok(version); }
        let _permit = self.residency.admit_wake(db)?;
        if !matches!(self.wake_locked(db, tenancy, &super::WakeBasis::Ordinary, SeatKind::Serving, None).await?, Outcome::Writing { .. }) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::ACT_OUTCOME, "The database is waiting for its first writer; retry the order"));
        }
        match self.heads.read_standing(db).await {
            Ok((signed, ..)) => Ok(signed),
            Err(error) => {
                self.give_up_signer(db, tenancy).await;
                Err(error)
            }
        }
    }

    /// Parks the writer that [`Self::sign_birth`] seated, for an act that ended without its own park. Nothing serves it.
    pub(super) async fn give_up_signer(&self, db: Db, tenancy: &Tenancy) {
        if let Err(error) = self.park_unserved_locked(db, tenancy).await {
            tracing::warn!(%db, code = %error.code.name, "The writer that signed a birth was released and not parked");
        }
    }

    /// Reopens the selected Resume or records its exact predecessor before seating. A restore that another caller left is
    /// settled first, and the dues are those of the version that the selection replaces.
    ///
    /// A Resume that another order left pending is finished first, however old the key of that order is. The order that finds
    /// it finished, here or earlier, is answered under its own key if it resumes the same suspension at the same cut
    /// ([`CompletedResume::answers`]). It selects nothing then, so a later suspension stands.
    pub async fn resume(
        &self, db: Db, suspension: &ResumeTarget, expected_cut: TerminalCut, order: ResumeOrder,
    ) -> Result<LifecycleOutcome> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        self.heads.settle_standing_restore(db).await?;
        let mut view = self.heads.head_view(db).await?.ok_or_else(Anomaly::ended)?;
        if view.standing.is_resuming_for_another(&order) {
            self.settle_left(db, &tenancy).await?;
            view = self.heads.head_view(db).await?.ok_or_else(Anomaly::ended)?;
        }
        if let Standing::Live { service: Service::Serving { resumed: Some(completed), .. }, .. } = &view.standing
            && (completed.selected.order == order || completed.answers(db, suspension, expected_cut))
        {
            self.report_resume(db, completed).await?;
            return self.resume_outcome(db, completed, &order).await;
        }
        let (resuming, found) = self.resume_selection(db, view, suspension, expected_cut, &order).await?;
        // A wake elsewhere may complete this order first.
        let completed = self.seal_resume(db, &tenancy, &resuming, found, true).await?;
        self.conclude_resume(db, &tenancy, &completed).await?;
        self.resume_outcome(db, &completed, &order).await
    }

    async fn resume_selection(
        &self, db: Db, view: HeadView, suspension: &ResumeTarget, expected_cut: TerminalCut, order: &ResumeOrder,
    ) -> Result<(Standing, Found)> {
        let current = view.standing;
        let exhausted = || rtdb_log::log_error(logkeeper_proto::Cause::Exhausted);
        Ok(match &current {
            Standing::Live { service: Service::Resuming { selected, .. }, .. } => {
                if &selected.order != order {
                    return Err(rtdb_cell_registers::standing::StandingRefusal::ResumeBusy { fingerprint: selected.order.fingerprint }.into_anomaly());
                }
                (current, Found::Selected { version: view.version, writer_epoch: view.writer_epoch })
            }
            Standing::Live { service: service @ Service::Suspended { identity, fence, cut: stands, verified_through, fence_sealed, relied_on, .. }, .. } => {
                current.require_unquarantined(db)?;
                let retired_through = service.retired_through();
                identity.admit_resume(db, suspension, *relied_on, retired_through, fence, &self.pool, &self.cell)?;
                let head = stands.line()?.version(rtdb_storage_encoding::coord::Lsn(view.position.0))?;
                if expected_cut != (TerminalCut { position: head.0, time_micros: view.time_micros }) {
                    return Err(Anomaly::head_moved(&MovedHead {
                        database: *db.0.as_bytes(), position: head.0, time_micros: view.time_micros, version: view.version,
                        held: Some(HeldSuspension {
                            scope: identity.held_scope(&self.pool, &self.cell), retry_key: identity.retry_key.clone(),
                        }),
                    }));
                }
                let due = self.heads.derive(db, Disposition::Serving).await?;
                let ResumeCut { cut, sealed } = self.heads.resume_cut(db, view.version, *fence, *fence_sealed).await?;
                let began = next_u64(view.version, exhausted)?;
                let successor_epoch = next_u64(began, exhausted)?;
                let selected = Box::new(ResumeSelection {
                    order: order.clone(), pool: self.pool.clone(), fence: *fence, cut, verified_through: *verified_through, successor_epoch,
                    fence_sealed: *fence_sealed, sealed, due,
                });
                let resuming = current.step(StandingEvent::BeginResume {
                    expected_head: ExpectedHead { position: view.position.0, version: view.version },
                    // Every epoch up to the head's, so that no late suspension under one of them freezes the resumed writer.
                    retire_through: suspension_w50_step::retire_through(retired_through, identity.writer_epoch, view.writer_epoch),
                    selected,
                }).map_err(rtdb_cell_registers::standing::StandingRefusal::into_anomaly)?;
                (resuming, Found::Suspended)
            }
            Standing::Ended(_) | Standing::Live { .. } => {
                require_live(db, &current)?;
                // A quarantine retires a Resume that has not completed, so its retry finds no pending selection.
                current.require_unquarantined(db)?;
                return Err(Anomaly::from_code(STANDING_STATE, "Database is not suspended"));
            }
        })
    }

    /// Ends what another caller left pending on the head of `db`, a restore or a Resume, before an act reads the head under
    /// the turn. Either would refuse the act until somebody ends it, and its own caller may never come back.
    pub(super) async fn settle_left(&self, db: Db, tenancy: &Tenancy) -> Result<()> {
        crate::lifecycle::aside(async {
            self.heads.settle_standing_restore(db).await?;
            match self.finish_left_resume(db, tenancy).await {
                // Another node finished it first.
                Err(error) if error.has_detail(public::HEAD_MOVED) => Ok(()),
                finished => finished,
            }
        }).await
    }

    /// [`Self::settle_left`] for a Suspend and a Drop, after which nobody writes. A Resume that cannot be finished is
    /// withdrawn, so that a database whose writer does not open can still be frozen and ended. The refusal of the Resume
    /// stands when nothing was withdrawn. `suspend` is the order of the Suspend.
    pub(super) async fn settle_or_withdraw(&self, db: Db, tenancy: &Tenancy, suspend: Option<&SuspensionId>) -> Result<()> {
        let Err(unfinished) = self.settle_left(db, tenancy).await else { return Ok(()) };
        match self.withdraw_left_resume(db, suspend).await {
            Ok(true) => Ok(()),
            Ok(false) | Err(_) => Err(unfinished),
        }
    }

    /// Gives the suspension back that the pending Resume selected, and answers whether it did. Only a head that still stands
    /// at the selection allows it. No writer was seated under it, so nobody has read or written at the selected epoch, and a
    /// seat that is still under way loses the compare of the head.
    ///
    /// A Suspend under another key takes the suspension over in the same write. A late copy of the Resume names the old one, so
    /// it does not lift what the caller of the Suspend is told. After a Drop the caller of the Resume can order it again.
    async fn withdraw_left_resume(&self, db: Db, suspend: Option<&SuspensionId>) -> Result<bool> {
        let exhausted = || rtdb_log::log_error(logkeeper_proto::Cause::Exhausted);
        let Some(HeadView { version, writer_epoch, standing, .. }) = self.heads.head_view(db).await? else { return Ok(false) };
        let Standing::Live { service: Service::Resuming { identity: held, selected, .. }, .. } = &standing else { return Ok(false) };
        let selected_at = next_u64(selected.cut.head_version, exhausted)?;
        if !matches!(left(selected_at, selected.successor_epoch, version, writer_epoch, false), Left::Seat) { return Ok(false); }
        let left_by = suspend.map_or(Withdrawal::GivenBack, |order| withdrawal(
            order == held, order.began_by.freeze() == SuspensionOrder::Rebuild, order.retry_key == held.retry_key,
            order.writer_epoch, held.writer_epoch, writer_epoch,
        ));
        let taken_over_by = match left_by {
            Withdrawal::Pending => return Ok(false),
            Withdrawal::GivenBack => None,
            Withdrawal::TakenOver => suspend.cloned(),
        };
        let next_standing = standing.step(StandingEvent::WithdrawResume {
            next_head_version: next_u64(version, exhausted)?, taken_over_by,
        }).map_err(rtdb_cell_registers::standing::StandingRefusal::into_anomaly)?;
        self.seal_withdrawal(db, version, next_standing).await
    }

    /// Writes what a withdrawn Resume leaves over the head of `version`, and answers whether it stands.
    async fn seal_withdrawal(&self, db: Db, version: u64, next_standing: Standing) -> Result<bool> {
        match self.heads.apply_seal(db, SealOp::WithdrawResume { expected_version: version, next_standing }).await? {
            SealOutcome::Sealed { version, .. } => {
                tracing::warn!(%db, version, "A Resume that could not be finished was withdrawn, and the database stays suspended");
                Ok(true)
            }
            SealOutcome::Equivocated(_) => Ok(false),
        }
    }

    /// Finishes the Resume that the head has recorded, if one is pending. Its caller may be gone, and until it is
    /// complete the head admits nothing else. The selection holds the order, so any node of the pool ends in the
    /// successor and the outcome that the caller's own repeat reads.
    pub(super) async fn finish_left_resume(&self, db: Db, tenancy: &Tenancy) -> Result<()> {
        let Some(HeadView { version, writer_epoch, standing, .. }) = self.heads.head_view(db).await? else { return Ok(()) };
        if !standing.is_resuming() { return Ok(()); }
        tracing::warn!(%db, version, "Finishing a Resume that its caller left");
        let completed = self.seal_resume(db, tenancy, &standing, Found::Selected { version, writer_epoch }, false).await?;
        self.conclude_resume(db, tenancy, &completed).await
    }

    /// [`Self::finish_left_resume`] for a due, which serves nobody: a writer seated here is parked again. It runs to its end.
    pub(crate) async fn settle_left_resume(self: &Arc<Self>, db: Db) -> Result<()> {
        let acts = Arc::clone(self);
        self.started.to_its_end(async move {
            let tenancy = acts.residency.tenancy(db);
            let _turn = tenancy.lock_turn().await;
            acts.finish_left_resume(db, &tenancy).await?;
            acts.park_unserved_locked(db, &tenancy).await
        }).await
    }

    /// Goes on from the head that was `found` until the successor that `resuming` selected is seated and complete. A caller that
    /// `looks` also takes the completion that another node made of the same order.
    async fn seal_resume(
        &self, db: Db, tenancy: &Tenancy, resuming: &Standing, found: Found, looks: bool,
    ) -> Result<Box<CompletedResume>> {
        let Standing::Live { service: Service::Resuming { selected, .. }, .. } = resuming else {
            return Err(resume_unsettled());
        };
        let first = resume_run::begin(selected.cut.head_version, selected.successor_epoch, found, looks);
        let port = |act| async move {
            Ok::<_, Infallible>(self.resume_act(db, tenancy, resuming, &selected.order, act).await.unwrap_or_else(Told::Failed))
        };
        let Ok(end) = drive(first, port).await;
        end.map_err(|unfinished| match unfinished {
            Unfinished::Unsettled => resume_unsettled(),
            Unfinished::Quarantined => quarantined(db),
            Unfinished::Exhausted => rtdb_log::log_error(logkeeper_proto::Cause::Exhausted),
            Unfinished::NotDone(error) | Unfinished::Failed(error) => error,
        })
    }

    /// Carries out one act of the Resume that `resuming` selected. An error says nothing of whether a write landed. A write that
    /// is known to have done nothing answers so.
    async fn resume_act(
        &self, db: Db, tenancy: &Tenancy, resuming: &Standing, order: &ResumeOrder, act: Act<EquivocationReport>,
    ) -> Result<Told<EquivocationReport, Anomaly, Box<CompletedResume>>> {
        let sealed = match act {
            Act::Select { over } => self.heads.apply_seal(db, SealOp::BeginResume {
                expected_version: over, next_standing: resuming.clone(),
            }).await,
            Act::Place { version, .. } => {
                let hot_at = seated_version(self.heads.locate(db).await?);
                return Ok(Told::Placed { hot: suspension_step::is_seated_at(hot_at, version) });
            }
            Act::Seat { over, epoch } => self.heads.apply_seal(db, SealOp::Seat {
                expected_version: over, permit: Permit::Own, writer_epoch: epoch, next_standing: resuming.clone(),
            }).await,
            Act::Complete { over, epoch, at } => { return self.complete_act(db, resuming, over, epoch, at).await; }
            Act::Quarantine(report) => {
                self.record_equivocation_quarantine(db, tenancy, &report).await?;
                return Ok(Told::Quarantined);
            }
            Act::Look => return Ok(Told::Seen(self.completed_order(db, order).await)),
        };
        Ok(told_of(sealed))
    }

    /// Completes the Resume that `resuming` selected over the head `over`, whose writer was seated at `epoch`.
    async fn complete_act(
        &self, db: Db, resuming: &Standing, over: u64, epoch: u64, at: u64,
    ) -> Result<Told<EquivocationReport, Anomaly, Box<CompletedResume>>> {
        let next_standing = resuming.step(StandingEvent::CompleteResume { successor_epoch: epoch, completion_version: at })
            .map_err(rtdb_cell_registers::standing::StandingRefusal::into_anomaly)?;
        let Standing::Live { service: Service::Serving { resumed: Some(completed), .. }, .. } = &next_standing else {
            return Err(resume_unsettled());
        };
        let record = completed.clone();
        Ok(match self.heads.apply_seal(db, SealOp::FinishResume { expected_version: over, next_standing }).await {
            Ok(SealOutcome::Sealed { version, writer_epoch, .. }) => Told::Completed { version, writer_epoch, record },
            unsealed => told_of(unsealed),
        })
    }

    /// The completed Resume of `order`, if the head shows it.
    async fn completed_order(&self, db: Db, order: &ResumeOrder) -> Option<Box<CompletedResume>> {
        let Ok(Some(HeadView { standing, .. })) = self.heads.head_view(db).await else { return None };
        let Standing::Live { service: Service::Serving { resumed: Some(completed), .. }, .. } = standing else { return None };
        (completed.selected.order == *order).then_some(completed)
    }

    /// Reports a Resume that this call completed. A writer whose report did not land is released, as after a wake.
    async fn conclude_resume(&self, db: Db, tenancy: &Tenancy, completed: &CompletedResume) -> Result<()> {
        let reported = self.report_resume(db, completed).await;
        if reported.is_err() { self.release_locked(db, tenancy).await; }
        reported
    }

    pub(super) async fn retain_completed_resume(&self, db: Db, standing: &Standing) -> Result<()> {
        let Standing::Live { service: Service::Serving { resumed: Some(completed), .. }, .. } = standing else {
            return Ok(());
        };
        use rtdb_store::register::UpdateOutcome;
        let order = &completed.selected.order;
        let pool = &completed.selected.pool;
        let key = self.records.receipt_key(pool, &order.key)?;
        let receipt = self.records.receipts().read(&key).await?;
        if let Some(record) = receipt {
            let outcome = self.resume_outcome(db, completed, order).await?;
            if confirms_resume(&record.value, order, &outcome)? {
                return Ok(());
            }
            self.report_resume(db, completed).await?;
            match self.records.finish_receipt(pool, &order.key, order.fingerprint, outcome.clone()).await? {
                UpdateOutcome::Applied(record) | UpdateOutcome::Unchanged(Some(record))
                    if confirms_resume(&record.value, order, &outcome)? => return Ok(()),
                _ => {}
            }
        }
        let watermark = self.records.receipt_watermarks().read(&self.records.receipt_watermark_key(pool)?).await?;
        if suspension_step::is_forgotten(order.key.issued_at_millis, watermark.map(|record| record.value)) { return Ok(()); }
        Err(resume_unsettled())
    }

    /// The resume's exact report, ranked at the writer epoch the resume seated, as that writer's own reports are
    /// ([`ReportPosition`]). Ranked at the completion version, one past the epoch, it would make every report of the
    /// resumed writer stale until its next park.
    async fn report_resume(&self, db: Db, completed: &CompletedResume) -> Result<()> {
        self.due_reporter.report(db.0, ReportPosition::sealed(completed.selected.successor_epoch, Lsn(completed.selected.cut.head_position)), &completed.selected.due).await?;
        self.heads.run_hygiene(db).await
    }

    /// The receipt of `order`, which `completed` answers. It carries both seals whole, because it outlives the database.
    async fn resume_outcome(&self, db: Db, completed: &CompletedResume, order: &ResumeOrder) -> Result<LifecycleOutcome> {
        let selected = &completed.selected;
        Ok(LifecycleOutcome::Resumed {
            identity: completed.identity.clone(),
            successor_epoch: selected.successor_epoch,
            evidence: Box::new(rtdb_cell_registers::records::ResumeEvidence {
                pool: selected.pool.clone(),
                retry_key: order.retry_key.clone(),
                suspension: selected.fence,
                cut: selected.cut,
                fence_sealed: self.heads.kept_seal(db, selected.fence_sealed).await?,
                sealed: self.heads.kept_seal(db, selected.sealed).await?,
            }),
        })
    }
}

pub(super) fn confirms_resume(
    record: &rtdb_cell_registers::records::ReceiptRecord,
    order: &ResumeOrder,
    outcome: &LifecycleOutcome,
) -> Result<bool> {
    let same_outcome = record.outcome.as_ref().map(|held| held == outcome);
    match suspension_step::receipt_tells(record.request_fingerprint == order.fingerprint, same_outcome) {
        ReceiptTells::Confirmed => Ok(true),
        ReceiptTells::Pending => Ok(false),
        ReceiptTells::Unsettled => Err(resume_unsettled()),
    }
}

/// The version of a head with a seated writer, whichever node it is on.
fn seated_version(located: Option<(u64, Place)>) -> Option<u64> {
    match located {
        Some((at, Place::Here | Place::Writer(_))) => Some(at),
        _ => None,
    }
}

/// What a write of a Resume tells its run.
fn told_of(sealed: std::result::Result<SealOutcome, Unsealed>) -> Told<EquivocationReport, Anomaly, Box<CompletedResume>> {
    match sealed {
        Ok(SealOutcome::Sealed { version, writer_epoch, .. }) => Told::Landed { version, writer_epoch },
        Ok(SealOutcome::Equivocated(report)) => Told::Equivocated(report),
        Err(Unsealed::NotWritten(error)) => Told::NotDone(error),
        Err(Unsealed::Unknown(error)) => Told::Failed(error),
    }
}

fn suspend_unfinished(db: Db, unfinished: suspend_run::Unfinished<Anomaly>) -> Anomaly {
    match unfinished {
        suspend_run::Unfinished::Unconfirmed =>
            Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN, "The original suspension seal cannot be confirmed"),
        suspend_run::Unfinished::Unsettled => crate::lifecycle::pool_heads::seal_unsettled(db),
        suspend_run::Unfinished::Failed(error) => error,
    }
}

pub(super) fn resume_unsettled() -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN, "The original Resume successor has not been confirmed")
}
