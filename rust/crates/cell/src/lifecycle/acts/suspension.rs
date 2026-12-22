//! Suspends and resumes a database at the selected writer epoch.

use rtdb_cell_membership::outcome::Outcome;

use super::*;
use crate::seat::SeatKind;

impl LifecycleActs {
    /// Amendment 8 suspension act: transitions `Standing` -> `Suspending` -> `Suspended`, releases
    /// any held seat/writer so the suspended database holds NO idle seat, and brackets the park
    /// seal with cover and exact reports.
    ///
    /// It freezes a serving database and a parked one. A restore that another caller left is settled first, and the dues are
    /// those of the version that the seal replaces, because a restore changes both. A database that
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
        self.heads.settle_standing_restore(db).await?;
        let (version, _, current) = self.heads.read_standing(db).await?;
        if let Standing::Live { service: Service::Suspended { identity: held, fence: cut, fence_sealed, .. }, .. } = &current
            && held == &identity
        {
            return Ok(LifecycleOutcome::Suspended { identity, cut: *cut, sealed: fence_sealed.clone() });
        }
        if let Standing::Live { service: Service::Suspended { identity: held, fence, retired_through, .. }, .. } = &current {
            if identity.writer_epoch <= *retired_through {
                return Err(Anomaly::gone("A resume retired the writer epoch that the suspension names"));
            }
            let next_version = version.checked_add(1).ok_or_else(|| rtdb_log::log_error(logkeeper_contract::Refusal::Exhausted))?;
            if let Some(next_standing) = current.relied_on_by(identity.began_by.freeze(), next_version)? {
                self.heads.apply_seal(db, SealOp::CommitStanding { expected_version: version, next_standing }).await?;
            }
            return Err(Anomaly::suspended(*held.database_id.as_bytes(), held.writer_epoch, Some((fence.head_position, fence.time_micros))));
        }
        current.require_not_resuming()?;
        self.retain_completed_resume(db, &current).await?;
        let version = if self.heads.is_unopened(db).await? {
            let _permit = self.residency.admit_wake(db)?;
            if !matches!(self.wake_locked(db, &tenancy, &super::WakeBasis::Ordinary, SeatKind::Serving, None).await?, Outcome::Writing { .. }) {
                return Err(Anomaly::from_code(rtdb_cell_records::errors::ACT_OUTCOME, "The database is waiting for its first writer; retry the suspension"));
            }
            self.heads.read_standing(db).await?.0
        } else {
            version
        };
        let successor = version.checked_add(1).ok_or_else(|| rtdb_log::log_error(logkeeper_contract::Refusal::Exhausted))?;
        let plan = SealPlan::for_park(
            self.heads.derive(db, Disposition::Parked).await?,
            SealOp::Suspend { expected_version: version, identity: identity.clone() },
            successor,
        );
        match self.execute_seal_plan_locked(db, &tenancy, plan, Vec::new()).await? {
            SealOutcome::Sealed { .. } => {
                let (_, _, standing) = self.heads.read_standing(db).await?;
                if let Standing::Live { service: Service::Suspended { identity: held, fence: cut, fence_sealed: sealed, .. }, .. } = standing
                    && held == identity
                {
                    return Ok(LifecycleOutcome::Suspended { identity, cut, sealed });
                }
                Err(Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN, "The original suspension seal cannot be confirmed"))
            }
            SealOutcome::Equivocated(_) => Err(Anomaly::from_code(rtdb_writer::errors::WRITER_QUARANTINED, "Writer equivocated during suspend; database quarantined")),
        }
    }

    /// Reopens the selected Resume or records its exact predecessor before seating. A restore that another caller left is
    /// settled first, and the dues are those of the version that the selection replaces.
    pub async fn resume(
        &self, db: Db, suspension: &ResumeTarget, expected_cut: TerminalCut, order: ResumeOrder,
    ) -> Result<LifecycleOutcome> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        self.heads.settle_standing_restore(db).await?;
        let view = self.heads.head_view(db).await?.ok_or_else(Anomaly::ended)?;
        let current = view.standing;
        let exhausted = || rtdb_log::log_error(logkeeper_contract::Refusal::Exhausted);
        let (resuming, pending_version) = match &current {
            Standing::Live { service: Service::Serving { resumed: Some(completed), .. }, .. }
                if completed.selected.order == order => {
                self.report_resume(db, completed).await?;
                return Ok(resume_outcome(completed));
            }
            Standing::Live { service: Service::Resuming { selected, .. }, .. } => {
                if selected.order != order {
                    return Err(rtdb_cell_records::standing::StandingRefusal::ResumeBusy { fingerprint: selected.order.fingerprint }.into_anomaly());
                }
                (current, view.version)
            }
            Standing::Live { service: Service::Suspended { identity, fence, verified_through, fence_sealed, relied_on, .. }, .. } => {
                current.require_unquarantined(db)?;
                let retired_through = match &current {
                    Standing::Live { service, .. } => service.retired_through(),
                    Standing::Ended(_) => unreachable!(),
                };
                identity.admit_resume(db, suspension, *relied_on, retired_through, fence)?;
                if expected_cut != (TerminalCut { position: view.position, time_micros: view.time_micros }) {
                    return Err(rtdb_cell_records::standing::StandingRefusal::HeadMismatch {
                        current_head: view.position, current_version: view.version, suspension_identity: identity.clone(),
                    }.into_anomaly());
                }
                let due = self.heads.derive(db, Disposition::Serving).await?;
                let ResumeCut { cut, sealed } = self.heads.resume_cut(db, view.version, *fence, fence_sealed.as_deref()).await?;
                let began = view.version.checked_add(1).ok_or_else(exhausted)?;
                let successor_epoch = began.checked_add(1).ok_or_else(exhausted)?;
                let selected = Box::new(ResumeSelection {
                    order, pool: self.pool.clone(), fence: *fence, cut, verified_through: *verified_through, successor_epoch,
                    fence_sealed: fence_sealed.clone(), sealed, due,
                });
                let resuming = current.step(StandingEvent::BeginResume {
                    expected_head: ExpectedHead { position: view.position, version: view.version },
                    // Every epoch up to the head's, so that no late suspension under one of them freezes the resumed writer.
                    retire_through: retired_through.max(identity.writer_epoch).max(view.writer_epoch),
                    selected,
                }).map_err(rtdb_cell_records::standing::StandingRefusal::into_anomaly)?;
                match self.heads.apply_seal(db, SealOp::BeginResume {
                    expected_version: view.version, next_standing: resuming.clone(),
                }).await? {
                    SealOutcome::Sealed { version, .. } if version == began => (resuming, version),
                    _ => return Err(resume_unsettled()),
                }
            }
            Standing::Live { .. } | Standing::Ended(_) => {
                // A quarantine retires a Resume that has not completed, so its retry finds no pending selection.
                current.require_unquarantined(db)?;
                return Err(Anomaly::from_code(STANDING_STATE, "Database is not suspended"));
            }
        };
        let Standing::Live { service: Service::Resuming { selected, .. }, .. } = &resuming else {
            return Err(resume_unsettled());
        };
        let successor_epoch = selected.successor_epoch;
        let predecessor = selected.cut.head_version.checked_add(1).ok_or_else(exhausted)?;
        let seated_version = if pending_version == predecessor {
            match self.heads.apply_seal(db, SealOp::Seat {
                expected_version: predecessor, permit: Permit::Own, writer_epoch: successor_epoch, next_standing: resuming.clone(),
            }).await? {
                SealOutcome::Sealed { version, writer_epoch, .. } if writer_epoch == successor_epoch && version == successor_epoch => version,
                SealOutcome::Sealed { .. } => return Err(resume_unsettled()),
                SealOutcome::Equivocated(report) => {
                    self.record_equivocation_quarantine(db, &tenancy, &report).await?;
                    return Err(quarantined(db));
                }
            }
        } else {
            // The keeper installed the original seat before this process lost its reply.
            let (version, place) = self.heads.locate(db).await?.ok_or_else(resume_unsettled)?;
            if version != pending_version || pending_version != successor_epoch || view.writer_epoch != successor_epoch
                || !matches!(place, Place::Here | Place::Writer(_))
            {
                return Err(resume_unsettled());
            }
            version
        };
        let completion_version = seated_version.checked_add(1).ok_or_else(exhausted)?;
        let next_standing = resuming.step(StandingEvent::CompleteResume { successor_epoch, completion_version })
            .map_err(rtdb_cell_records::standing::StandingRefusal::into_anomaly)?;
        let Standing::Live { service: Service::Serving { resumed: Some(completed), .. }, .. } = &next_standing else {
            return Err(resume_unsettled());
        };
        let outcome = resume_outcome(completed);
        match self.heads.apply_seal(db, SealOp::FinishResume {
            expected_version: seated_version, next_standing: next_standing.clone(),
        }).await? {
            SealOutcome::Sealed { version, writer_epoch, .. } if version == completion_version && writer_epoch == successor_epoch => {
                self.report_resume(db, completed).await?;
                Ok(outcome)
            }
            _ => Err(resume_unsettled()),
        }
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
            let outcome = resume_outcome(completed);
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
        let watermark = self.records.receipt_watermarks()
            .read(&self.records.receipt_watermark_key(pool)?).await?.map_or(i64::MIN, |record| record.value);
        if order.key.issued_at_millis <= watermark { return Ok(()); }
        Err(resume_unsettled())
    }

    /// The resume's exact report, ranked at the writer epoch the resume seated, as that writer's own reports are
    /// ([`ReportPosition`]). Ranked at the completion version, one past the epoch, it would make every report of the
    /// resumed writer stale until its next park.
    async fn report_resume(&self, db: Db, completed: &CompletedResume) -> Result<()> {
        self.due_reporter.report(db.0, ReportPosition::sealed(completed.selected.successor_epoch, Lsn(completed.selected.cut.head_position)), &completed.selected.due).await?;
        self.heads.run_hygiene(db).await
    }

}

pub(super) fn confirms_resume(
    record: &rtdb_cell_records::records::ReceiptRecord,
    order: &ResumeOrder,
    outcome: &LifecycleOutcome,
) -> Result<bool> {
    if record.request_fingerprint != order.fingerprint {
        return Err(resume_unsettled());
    }
    match &record.outcome {
        None => Ok(false),
        Some(held) if held == outcome => Ok(true),
        Some(_) => Err(resume_unsettled()),
    }
}

fn resume_outcome(completed: &CompletedResume) -> LifecycleOutcome {
    rtdb_cell_records::records::LifecycleOutcome::Resumed {
        identity: completed.identity.clone(),
        successor_epoch: completed.selected.successor_epoch,
        resumed_position: completed.selected.cut.head_position,
        evidence: Box::new(rtdb_cell_records::records::ResumeEvidence {
            pool: completed.selected.pool.clone(),
            retry_key: completed.selected.order.retry_key.clone(),
            suspension: completed.selected.fence,
            cut: completed.selected.cut,
            fence_sealed: completed.selected.fence_sealed.clone(),
            sealed: completed.selected.sealed.clone(),
        }),
    }
}

pub(super) fn resume_unsettled() -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN, "The original Resume successor has not been confirmed")
}
