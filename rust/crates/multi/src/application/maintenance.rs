use std::{sync::Arc, time::Duration};

use rtdb_db::{JOURNAL_CHECKPOINT_RECORDS, RETAINED_RECORD_CHARGE_UPPER_BOUND};
use rtdb_directory::{ApplicationCheckpointProbe, DeploymentRecord, Directory, Lifecycle, MemberRecord, StorageNamespaces, now_ms};
use rtdb_node::MultiServing;
#[cfg(unix)]
use rtdb_server::multi::{HostedRecovery, HostedRecoveryPass};
use rtdb_server::multi::HostedRecoveryCursor;
use rtdb_server::multi::activation::Binding;
use rtdb_stream_journal::Lsn;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio_util::sync::CancellationToken;

use super::CellApplication;
use crate::control::{self, ControlKey, ParkedApplication, Request, Response};

const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(10);
#[cfg(unix)]
const RECOVERY_INTERVAL: Duration = Duration::from_secs(1);
#[cfg(unix)]
const RECOVERY_BACKOFF_LIMIT: Duration = Duration::from_secs(8);
const MAINTENANCE_TIMEOUT: Duration = Duration::from_secs(30);

impl CellApplication {
    pub(crate) async fn reap(
        &self, directory: Arc<dyn Directory>, control: ControlKey, #[cfg(unix)] recovery: Option<HostedRecovery>, cancellation: CancellationToken,
    ) -> Result<()> {
        #[cfg(unix)]
        if let Some(recovery) = &recovery {
            recovery.require_authority(&self.authority)?;
        }
        let namespaces = self.storage_namespaces().await?;
        let maintenance = self.reap_maintenance(directory.as_ref(), namespaces, &control, &cancellation);
        let moves = self.reap_regional_moves(directory.as_ref(), &control, &cancellation);
        #[cfg(unix)]
        {
            let recoveries = async {
                if let Some(recovery) = &recovery {
                    self.reap_recoveries(directory.as_ref(), namespaces, recovery, &cancellation).await;
                }
            };
            let warm = async {
                if let Some(recovery) = &recovery {
                    self.reap_prepared_checkpoints(directory.as_ref(), namespaces, &control, recovery, &cancellation).await;
                }
            };
            let source_drains = self.reap_source_drains(directory.as_ref(), namespaces, &cancellation);
            tokio::join!(maintenance, recoveries, warm, source_drains, moves);
        }
        #[cfg(not(unix))]
        tokio::join!(maintenance, moves);
        Ok(())
    }

    async fn reap_regional_moves(&self, directory: &dyn Directory, control: &ControlKey, cancellation: &CancellationToken) {
        use futures::StreamExt as _;

        let mut cursor = HostedRecoveryCursor::default();
        loop {
            let pass = async {
                match self.authority.hosted_move_work(&mut cursor).await {
                    Ok(items) => futures::stream::iter(items).for_each_concurrent(8, |work| async move {
                        match tokio::time::timeout(Duration::from_secs(90),
                            Box::pin(self.resume_regional_move(directory, &work, control)),
                        ).await {
                            Ok(Ok(())) => (),
                            Ok(Err(error)) => tracing::debug!(operation = %work.order.operation_id, code = %error.code, "Regional move deferred"),
                            Err(_) => tracing::debug!(operation = %work.order.operation_id, "Regional move will resume on the next pass"),
                        }
                    }).await,
                    Err(error) => tracing::warn!(code = %error.code, "Regional move queue unavailable"),
                }
            };
            if cancellation.run_until_cancelled(Box::pin(pass)).await.is_none() ||
                cancellation.run_until_cancelled(tokio::time::sleep(Duration::from_secs(1))).await.is_none()
            {
                return;
            }
        }
    }

    async fn reap_maintenance(
        &self, directory: &dyn Directory, namespaces: StorageNamespaces, control: &ControlKey, cancellation: &CancellationToken,
    ) {
        let mut interval = tokio::time::interval(MAINTENANCE_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = interval.tick() => (),
            }
            let pass = async {
                if let Err(error) = Box::pin(self.advance_retirements(directory, namespaces)).await {
                    tracing::warn!(code = %error.code, "Application retirement pass deferred");
                }
                self.maintenance_pass(directory, namespaces, control).await
            };
            match cancellation.run_until_cancelled(pass).await {
                Some(Err(error)) => tracing::warn!(code = %error.code, "Application maintenance pass deferred"),
                Some(Ok(())) => (),
                None => return,
            }
        }
    }

    #[cfg(unix)]
    async fn reap_prepared_checkpoints(
        &self, directory: &dyn Directory, namespaces: StorageNamespaces, control: &ControlKey,
        recovery: &HostedRecovery, cancellation: &CancellationToken,
    ) {
        let mut cursor = HostedRecoveryCursor::default();
        loop {
            let pass = recovery.warm_batch(
                &self.authority, &mut cursor,
                |name, order| async move {
                    Ok(directory.deployment_by_name(&name).await?.is_some_and(|record| {
                        record.lifecycle == Lifecycle::Restoring && record.storage_namespaces == Some(namespaces)
                            && record.recovery_standby.is_some_and(|standby| standby.operation == order.operation_id)
                    }))
                },
                |name, order, offer| async move {
                    let Some(mut record) = directory.deployment_by_name(&name).await?.filter(|record| {
                        record.lifecycle == Lifecycle::Restoring && record.storage_namespaces == Some(namespaces)
                            && record.recovery_standby.is_some_and(|standby| standby.operation == order.operation_id)
                    }) else { return Ok(false); };
                    record.lifecycle = Lifecycle::Live;
                    let members = directory.members().await?.into_iter()
                        .filter(|member| member.storage_namespaces == Some(namespaces))
                        .map(|member| (member.id.clone(), member)).collect();
                    let Some(address) = crate::gateway::writer_candidates(&record, &members, now_ms()).first()
                        .and_then(|member| member.control_address.as_deref()) else { return Ok(false); };
                    let reply = control::call(address, &Request::WarmRecovery { name, order, offer }, MAINTENANCE_TIMEOUT, control).await?;
                    Ok(matches!(reply, Response::Done))
                },
            );
            match cancellation.run_until_cancelled(Box::pin(pass)).await {
                Some(Ok(())) => (),
                Some(Err(error)) => tracing::warn!(code = %error.code, "Prepared recovery warm pass deferred"),
                None => return,
            }
            if cancellation.run_until_cancelled(tokio::time::sleep(RECOVERY_INTERVAL)).await.is_none() { return; }
        }
    }

    #[cfg(unix)]
    async fn reap_recoveries(
        &self, directory: &dyn Directory, namespaces: StorageNamespaces, recovery: &HostedRecovery, cancellation: &CancellationToken,
    ) {
        let mut cursor = HostedRecoveryCursor::default();
        let mut backoff = RECOVERY_INTERVAL;
        loop {
            let pass = Box::pin(self.advance_recoveries(directory, namespaces, recovery, &mut cursor));
            let failed = match cancellation.run_until_cancelled(pass).await {
                Some(Ok(pass)) => pass.deferred && pass.published == 0 && pass.acknowledged == 0,
                Some(Err(error)) => {
                    tracing::warn!(code = %error.code, "Application recovery pass deferred");
                    true
                }
                None => return,
            };
            if !failed { backoff = RECOVERY_INTERVAL; }
            if cancellation.run_until_cancelled(tokio::time::sleep(backoff)).await.is_none() { return; }
            if failed { backoff = (backoff * 2).min(RECOVERY_BACKOFF_LIMIT); }
        }
    }

    async fn advance_retirements(&self, directory: &dyn Directory, namespaces: StorageNamespaces) -> Result<()> {
        for record in directory.take_application_retirements(namespaces, now_ms()).await? {
            if let Err(error) = Box::pin(self.resume_disposal(directory, &record, namespaces)).await {
                tracing::warn!(database = record.name, code = %error.code, "Application retirement deferred");
            }
        }
        Ok(())
    }

    #[cfg(unix)]
    async fn advance_recoveries(
        &self, directory: &dyn Directory, namespaces: StorageNamespaces, recovery: &HostedRecovery, cursor: &mut HostedRecoveryCursor,
    ) -> Result<HostedRecoveryPass> {
        recovery.advance_batch(
            &self.authority, cursor,
            |name, order| async move {
                let Some(record) = directory.deployment_by_name(&name).await?.filter(|record| {
                    record.storage_namespaces == Some(namespaces)
                }) else { return Ok(false); };
                match record.lifecycle {
                    Lifecycle::Live | Lifecycle::Quarantined => Ok(record.install_attempt.is_none() && record.regional_placement.is_none()),
                    Lifecycle::Restoring if record.holder.is_none() && record.install_attempt.is_some() && record.regional_placement.is_none() => {
                        let installation = record.id.parse().map_err(|_| super::install_conflict())?;
                        let selection = self.authority.hosted_recovery_placement(&name, installation, &record.org, order).await?;
                        let media = rtdb_server::multi::activation::HostedDurability::new(self.journal.anchor(), namespaces.objects, namespaces.keys)?;
                        selection.require_durability(media)?;
                        Ok(selection.published.is_none() && selection.standby_reserved
                            && record.install_attempt == Some(selection.reservation.attempt)
                            && record.recovery_standby.is_some_and(|standby| {
                                standby.operation == order.operation_id && Some(standby.selection) == selection.selection
                            }))
                    }
                    _ => Ok(false),
                }
            },
            |name, binding| async move {
                self.rearm_application_checkpoint(directory, namespaces, &name, binding).await
            },
        ).await
    }

    async fn maintenance_pass(
        &self, directory: &dyn Directory, namespaces: StorageNamespaces, control: &ControlKey,
    ) -> Result<()> {
        let mut members = None;
        for probe in directory.take_application_checkpoint_probes(namespaces, now_ms()).await? {
            let record = &probe.record;
            if let Err(error) = self.checkpoint_parked(directory, &probe, &mut members, control).await {
                tracing::warn!(database = record.name, code = %error.code, "Parked application checkpoint deferred");
            }
        }
        Ok(())
    }

    pub(crate) async fn maintenance_incarnation(&self, name: &str) -> Result<Option<uuid::Uuid>> {
        Ok(self.serving_application(name).await?.map(|selected| selected.binding.incarnation))
    }

    pub(crate) async fn release_published_recovery_hold(&self, name: &str, driver: &MultiServing) -> Result<()> {
        self.authority.release_published_recovery_hold(name, driver).await
    }

    pub(super) async fn rearm_application_checkpoint(
        &self, directory: &dyn Directory, namespaces: StorageNamespaces, name: &str, binding: Binding,
    ) -> Result<()> {
        let pending = || Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/application-checkpoint-rearm",
            "The destination installation could not record the published recovery");
        let current = self.authority.status(name).await?.binding;
        if current.revision > binding.revision { return Ok(()); }
        if current != binding { return Err(pending()); }
        for _ in 0..8 {
            let Some(mut record) = directory.deployment_by_name(name).await?.filter(|record| {
                record.storage_namespaces == Some(namespaces)
            }) else { return Err(pending()); };
            let rearmed = record.rearm_application_checkpoint(binding.revision);
            if record.lifecycle == Lifecycle::Restoring {
                if record.regional_placement.is_some() { return Ok(()); }
                let installation = record.id.parse().map_err(|_| pending())?;
                let Some(active) = self.authority.active_hosted_binding(name, installation, &record.org).await? else { return Err(pending()); };
                if active.binding != binding || !record.recovery_standby.is_some_and(|standby| Some(standby.operation) == active.recovery_operation)
                    || record.install_attempt != Some(active.install_attempt) || record.holder.is_some()
                {
                    return Err(pending());
                }
                let selected = self.serving_application(name).await?.filter(|selected| selected.binding == binding).ok_or_else(pending)?;
                selected.require_commissioned_namespaces(namespaces.objects, namespaces.keys)?;
                record.lifecycle = Lifecycle::Live;
            } else if !rearmed {
                return Ok(());
            }
            let expected = record.version;
            if directory.replace_deployment(record, expected).await.into_applied()?.is_some() { return Ok(()); }
        }
        Err(pending())
    }

    async fn checkpoint_parked(
        &self, directory: &dyn Directory, probe: &ApplicationCheckpointProbe,
        members: &mut Option<Vec<MemberRecord>>, control: &ControlKey,
    ) -> Result<()> {
        let record = &probe.record;
        let Some(selected) = self.serving_application(&record.name).await? else { return Ok(()); };
        if !record.observes_application_checkpoint_recovery(selected.binding.revision) { return Ok(()); }
        let Some(placement) = ParkedApplication::observe(record, now_ms(), selected.binding.incarnation) else { return Ok(()); };
        let prefix = self.journal.retained_prefix(selected.stream).await.map_err(journal_error)?;
        let (head, floor) = (prefix.head, prefix.floor);
        if head < selected.minimum_head { return Ok(()); }
        if !record.application_checkpoint_recovery_pending()
            && checkpoint_probe_within_bounds(head, floor, self.journal.stream_quota_bytes())
        {
            if self.serving_application(&record.name).await? == Some(selected) {
                directory.complete_application_checkpoint_probe(&record.id, record.version, probe.claim, selected.binding.revision).await?;
            }
            return Ok(());
        }
        if members.is_none() { *members = Some(directory.members().await?); }
        let Some(node) = maintenance_node(record, members.as_deref().expect("loaded members"), now_ms())
            else { return Ok(()); };
        let request = Request::MaintainApplication { name: record.name.clone(), parked: Some(placement) };
        match control::call(node, &request, MAINTENANCE_TIMEOUT, control).await? {
            Response::ApplicationMaintained { .. } => Ok(()),
            Response::Refused { code, message } => Err(Anomaly::new(AnomalyCategory::Unavailable, code, message)),
            _ => Err(Anomaly::incorrect("rtdb.multi/application-maintenance", "The node did not acknowledge application maintenance")),
        }
    }
}

fn checkpoint_probe_within_bounds(head: Lsn, floor: Lsn, quota: u64) -> bool {
    let Some(records) = head.0.checked_add(1).and_then(|end| end.checked_sub(floor.0)) else { return false; };
    floor.0 != 0 && records < JOURNAL_CHECKPOINT_RECORDS
        && records.saturating_mul(RETAINED_RECORD_CHARGE_UPPER_BOUND) < quota.div_ceil(2)
}

fn journal_error(error: rtdb_stream_journal::JournalError) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/application-journal", error.to_string())
}

fn maintenance_node<'a>(record: &DeploymentRecord, members: &'a [MemberRecord], now: i64) -> Option<&'a str> {
    let candidates: Vec<_> = members.iter().filter(|member| {
        member.storage_namespaces == record.storage_namespaces
            && member.control_address.is_some() && record.may_place_on(member, now)
    }).collect();
    let member = rtdb_affinity::rank(&record.storage_identity(), &candidates, |member| member.id.as_str())
        .into_iter().copied().next()?;
    member.control_address.as_deref()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn application_checkpoint_probe_requires_proof_of_both_bounds() {
        let floor = Lsn(7_000);
        assert!(checkpoint_probe_within_bounds(Lsn(floor.0 - 1), floor, 1));
        assert!(!checkpoint_probe_within_bounds(Lsn(floor.0 - 2), floor, u64::MAX));
        assert!(!checkpoint_probe_within_bounds(floor, Lsn(0), u64::MAX));
        assert!(!checkpoint_probe_within_bounds(Lsn(u64::MAX), Lsn(u64::MAX), u64::MAX));
        assert!(checkpoint_probe_within_bounds(Lsn(floor.0 + JOURNAL_CHECKPOINT_RECORDS - 2), floor, u64::MAX));
        assert!(!checkpoint_probe_within_bounds(Lsn(floor.0 + JOURNAL_CHECKPOINT_RECORDS - 1), floor, u64::MAX));
        assert!(!checkpoint_probe_within_bounds(floor, floor, RETAINED_RECORD_CHARGE_UPPER_BOUND * 2));
    }

    #[test]
    fn application_checkpoint_observation_excludes_reparked_recreated_and_moving_deployments() {
        let mut record = DeploymentRecord::new("example", "organization", 0);
        record.storage_namespaces = Some(StorageNamespaces { objects: uuid::Uuid::new_v4(), keys: [1; 32] });
        let application = uuid::Uuid::new_v4();
        let parked = ParkedApplication::observe(&record, 0, application).unwrap();
        assert!(parked.matches(&record, 0));
        let mut recreated = record.clone();
        recreated.incarnation += 1;
        assert!(!parked.matches(&recreated, 0));
        record.version += 1;
        assert!(!parked.matches(&record, 0));
        let node = rtdb_directory::MemberId("worker".into());
        record.holder = Some(node.clone());
        assert!(ParkedApplication::observe(&record, 0, application).is_none());
        record.holder = None;
        record.placement_move = Some(rtdb_directory::PlacementMove {
            target: node, request: uuid::Uuid::new_v4(), expires_at_ms: 50,
        });
        assert!(ParkedApplication::observe(&record, 0, application).is_none());
        assert!(ParkedApplication::observe(&record, 50, application).is_some());
    }
}
