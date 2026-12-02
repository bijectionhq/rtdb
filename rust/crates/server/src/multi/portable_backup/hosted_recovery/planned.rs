use super::{ActivationAuthority, Future, HostedRecovery, HostedReservation, Operation, PlannedRecovery, PlannedStandby,
    RecoveryAdmission, Result, Status, configuration};

impl HostedRecovery {
    pub(super) async fn prepare_planned<Standby>(
        &self, authority: &ActivationAuthority, name: &str, operation: Operation, plan: PlannedRecovery,
        reservation: &HostedReservation,
        standby: &(impl Fn(String, Operation, HostedReservation, PlannedStandby) -> Standby + Sync),
        admission: &RecoveryAdmission,
    ) -> Result<bool>
    where
        Standby: Future<Output = Result<()>> + Send,
    {
        let Status::Pending { grants_closed, prepared_move, .. } = authority.recovery_status(name, operation).await?
        else { return Ok(false); };
        if grants_closed { return Ok(true); }
        if let Some(prepared) = &prepared_move
            && prepared.funding_resume_pending()
        {
            let journal = super::root_stream::connect_journal(&self.source)?;
            authority.finish_funded_delta_resume(name, operation, &journal).await?;
            return Ok(false);
        }

        let remaining = plan.remaining();
        if !remaining.is_zero() {
            let step = async {
                let capacity = self.settings.planned_move_capacity.ok_or_else(configuration)?;
                let stage = self.stage(name, operation);
                if prepared_move.is_none() {
                    let _permit = admission.installations.acquire().await.expect("installation admission is open");
                    stage.clone().prestage_live(authority, plan.budget).await?;
                }
                standby(name.to_owned(), operation, reservation.clone(), PlannedStandby::Reserve { capacity }).await?;
                match stage.reserve_delta(authority).await {
                    Ok(_) => (),
                    Err(error) if matches!(error.code.as_str(), "rtdb/recovery-delta-unavailable" | "rtdb/backup-stage-source") => {
                        let _permit = admission.installations.acquire().await.expect("installation admission is open");
                        stage.prestage_live(authority, plan.budget).await?;
                        return Ok(false);
                    }
                    Err(error) => return Err(error),
                }
                let _permit = admission.transitions.acquire().await.expect("transition admission is open");
                authority.freeze_recovery(name, operation).await?;
                Ok(true)
            };
            if let Ok(result) = tokio::time::timeout(remaining, step).await { return result; }
        }

        if authority.queue_funded_delta_resume(name, operation).await? {
            let journal = super::root_stream::connect_journal(&self.source)?;
            authority.finish_funded_delta_resume(name, operation, &journal).await?;
        } else {
            authority.cancel_recovery(name, operation).await?;
        }
        tracing::info!(target: "rtdb::recovery", operation_id = %operation.operation_id, "Planned recovery expired before freeze");
        Ok(false)
    }
}
