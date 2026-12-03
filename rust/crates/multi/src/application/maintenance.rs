use std::{sync::Arc, time::Duration};

use rtdb_directory::{ApplicationCheckpointProbe, DeploymentRecord, Directory, MemberRecord, StorageNamespaces, now_ms};
use rtdb_node::MultiServing;
use rtdb_server::multi::HostedRecoveryCursor;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio_util::sync::CancellationToken;

use super::CellApplication;
use crate::control::{self, ControlKey, ParkedApplication, Request, Response};

const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(10);
const MAINTENANCE_TIMEOUT: Duration = Duration::from_secs(30);

impl CellApplication {
    pub(crate) async fn reap(
        &self, directory: Arc<dyn Directory>, control: ControlKey, cancellation: CancellationToken,
    ) -> Result<()> {
        let namespaces = self.storage_namespaces().await?;
        let maintenance = self.reap_maintenance(directory.as_ref(), namespaces, &control, &cancellation);
        let moves = self.reap_regional_moves(directory.as_ref(), &control, &cancellation);
        #[cfg(unix)]
        {
            let source_drains = self.reap_source_drains(directory.as_ref(), namespaces, &control, &cancellation);
            tokio::join!(maintenance, source_drains, moves);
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

    async fn advance_retirements(&self, directory: &dyn Directory, namespaces: StorageNamespaces) -> Result<()> {
        for record in directory.take_application_retirements(namespaces, now_ms()).await? {
            if let Err(error) = Box::pin(self.resume_disposal(directory, &record, namespaces)).await {
                tracing::warn!(database = record.name, code = %error.code, "Application retirement deferred");
            }
        }
        Ok(())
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

    async fn checkpoint_parked(
        &self, directory: &dyn Directory, probe: &ApplicationCheckpointProbe,
        members: &mut Option<Vec<MemberRecord>>, control: &ControlKey,
    ) -> Result<()> {
        let record = &probe.record;
        let Some(selected) = self.serving_application(&record.name).await? else { return Ok(()); };
        if !record.observes_application_checkpoint_recovery(selected.binding.revision) { return Ok(()); }
        let Some(placement) = ParkedApplication::observe(record, now_ms(), selected.binding.incarnation) else { return Ok(()); };
        let prefix = self.journal.retained_prefix(selected.stream).await.map_err(journal_error)?;
        if prefix.head < selected.minimum_head { return Ok(()); }
        if !record.application_checkpoint_recovery_pending() {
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
    fn application_checkpoint_observation_excludes_reparked_recreated_and_moving_deployments() {
        let mut record = DeploymentRecord::new("example", "organization", 0);
        record.storage_namespaces = Some(StorageNamespaces { objects: uuid::Uuid::new_v4(), keys: [1; 32] });
        let application = uuid::Uuid::new_v4();
        let parked = ParkedApplication::observe(&record, 0, application).unwrap();
        assert!(parked.matches(&record, 0));
        let mut recreated = record.clone();
        recreated.slot_generation += 1;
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
