use std::{num::NonZeroU64, time::Duration};

#[cfg(unix)]
use tokio_util::sync::CancellationToken;

use rtdb_directory::{DeploymentRecord, Directory, ReplaceOutcome, StorageNamespaces};
use rtdb_server::multi::activation::{HostedDurability, HostedRecoveryOrder, HostedRecoverySource,
    HostedReservation, HostedSourceDrainWork};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

use super::{CellApplication, install_conflict};
#[cfg(unix)]
use crate::control::{self, ControlKey, Request};

impl CellApplication {
    pub(crate) async fn prepare_recovery(
        &self, _directory: &dyn Directory, _name: &str, _org: &str, _installation: Uuid, _order: HostedRecoveryOrder, _capacity: u64,
    ) -> Result<()> {
        Err(rtdb_node::serving::backup_retired())
    }

    pub(crate) async fn release_recovery(
        &self, _directory: &dyn Directory, _name: &str, _org: &str, _installation: Uuid, _order: HostedRecoveryOrder,
    ) -> Result<()> {
        Err(rtdb_node::serving::backup_retired())
    }

    pub(crate) async fn drain_recovery_source(
        &self, directory: &dyn Directory, name: &str, org: &str, installation: Uuid, order: HostedRecoveryOrder,
    ) -> Result<bool> {
        let namespaces = self.retirement_namespaces().await?;
        let media = HostedDurability::new(self.journal.anchor(), namespaces.objects, namespaces.keys)?;
        let Some(source) = self.authority.hosted_recovery_source_drain(name, installation, org, order, media).await? else {
            return Ok(true);
        };
        let reservation = HostedReservation { installation, org: org.to_owned(), attempt: source.install_attempt };
        match self.observe_source_grants(directory, name, &reservation, source, namespaces, media).await? {
            Some(false) => (),
            observed => return Ok(observed.unwrap_or(false)),
        }
        let scope = |record: &DeploymentRecord| matches_recovery_source(record, installation, org, source, namespaces);
        let drained = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let Some(record) = directory.deployment_by_name(name).await?.filter(|record| {
                    scope(record) && record.recovery_enrollment_closed
                }) else { return Ok(false); };
                let Some(census) = record.serving_residences else { return Ok(false); };
                if census.is_empty() {
                    return self.authority.record_recovery_source_grants(name, installation, org, source, media, Vec::new()).await;
                }
            }
        }).await;
        drained.unwrap_or(Ok(false))
    }

    async fn observe_source_grants(
        &self, directory: &dyn Directory, name: &str, reservation: &HostedReservation,
        source: HostedRecoverySource, namespaces: StorageNamespaces, media: HostedDurability,
    ) -> Result<Option<bool>> {
        let scope = |record: &DeploymentRecord| {
            matches_recovery_source(record, reservation.installation, &reservation.org, source, namespaces)
        };
        let Some(record) = fence_source_enrollment(directory, name, source.order, scope).await? else { return Ok(None); };
        let Some(census) = record.serving_residences else { return Ok(None); };
        let drained = self.authority.record_recovery_source_grants(name, reservation.installation, &reservation.org,
            source, media, census.into_iter().map(|member| member.instance).collect()).await?;
        Ok(Some(drained))
    }

    #[cfg(unix)]
    pub(super) async fn reap_source_drains(
        &self, directory: &dyn Directory, namespaces: StorageNamespaces, control: &ControlKey, cancellation: &CancellationToken,
    ) {
        let media = match HostedDurability::new(self.journal.anchor(), namespaces.objects, namespaces.keys) {
            Ok(media) => media,
            Err(error) => {
                tracing::warn!(code = %error.code, "Source drain unavailable");
                return;
            }
        };
        let run = self.authority.run_source_drain_queue(cancellation, |work| async move {
            let attempted = async {
                if let Some(reservation) = self.authority.resolve_source_drain(&work, media).await? {
                    if work.prepared_attempt.is_some() {
                        self.observe_prepared_source_grants(directory, &work, &reservation, namespaces, media, control).await?;
                    } else {
                        self.observe_source_grants(directory, &work.database, &reservation, work.source, namespaces, media).await?;
                    }
                }
                Ok::<_, Anomaly>(())
            }.await;
            if let Err(error) = attempted {
                tracing::warn!(target: "rtdb::recovery", operation_id = %work.source.order.operation_id,
                    code = %error.code, "Source drain deferred");
            }
        });
        if let Err(error) = Box::pin(run).await {
            tracing::warn!(code = %error.code, "Source drain unavailable");
        }
    }

    pub(crate) async fn prepared_source_draining(&self, work: &HostedSourceDrainWork, record: &DeploymentRecord) -> Result<bool> {
        let Some(namespaces) = record.storage_namespaces else { return Ok(false); };
        let installation = record.id.parse().map_err(|_| install_conflict())?;
        if !matches_prepared_source(record, installation, &record.org, work.source, namespaces) { return Ok(false); }
        let media = HostedDurability::new(self.journal.anchor(), namespaces.objects, namespaces.keys)?;
        self.authority.prepared_source_draining(work, installation, &record.org, media).await
    }

    #[cfg(unix)]
    async fn observe_prepared_source_grants(
        &self, directory: &dyn Directory, work: &HostedSourceDrainWork, reservation: &HostedReservation,
        namespaces: StorageNamespaces, media: HostedDurability, control: &ControlKey,
    ) -> Result<()> {
        let enrolled = || async {
            Ok::<_, Anomaly>(directory.deployment_by_name(&work.database).await?.filter(|record| {
                matches_prepared_source(record, reservation.installation, &reservation.org, work.source, namespaces)
            }).and_then(|record| record.serving_residences))
        };
        // This read follows the certified pause. A later registration cannot renew a grant for this attempt.
        let Some(cohort) = enrolled().await? else { return Ok(()); };
        futures::future::join_all(cohort.iter().map(|residence| async move {
            let request = Request::ReleasePreparedSource { work: work.clone(), residence: residence.instance };
            let _ = control::call(&residence.control_address, &request, Duration::from_secs(2), control).await;
        })).await;
        if enrolled().await?.is_some_and(|remaining| remaining.is_empty()) {
            self.authority.record_prepared_source_drained(work, media).await?;
            tracing::info!(target: "rtdb::recovery", operation_id = %work.source.order.operation_id,
                "Prepared source grants drained");
        }
        Ok(())
    }
}

fn matches_recovery_source(
    record: &DeploymentRecord, installation: Uuid, org: &str, source: HostedRecoverySource, namespaces: StorageNamespaces,
) -> bool {
    record.id == installation.to_string() && record.org == org && record.install_attempt == Some(source.install_attempt)
        && record.storage_namespaces == Some(namespaces) && record.slot_generation == 1
        && record.observes_application_checkpoint_recovery(source.order.predecessor.revision)
        && match (record.regional_placement, source.serving_operation) {
            (Some(placement), Some(operation)) => {
                Some(placement.epoch) == NonZeroU64::new(source.serving_epoch) && placement.operation == operation
            }
            (None, None) => source.serving_epoch == 0
                && record.recovery_standby.map(|standby| standby.operation) == source.recovery_operation,
            _ => false,
        }
}

fn matches_prepared_source(
    record: &DeploymentRecord, installation: Uuid, org: &str, source: HostedRecoverySource, namespaces: StorageNamespaces,
) -> bool {
    matches_recovery_source(record, installation, org, source, namespaces) && record.writer_pool().is_some()
        && !record.application_retirement_requested && record.writer_handoff_pin.is_none()
}

async fn fence_source_enrollment(
    directory: &dyn Directory, name: &str, order: HostedRecoveryOrder, scope: impl Fn(&DeploymentRecord) -> bool,
) -> Result<Option<DeploymentRecord>> {
    for _ in 0..8 {
        let Some(mut record) = directory.deployment_by_name(name).await?.filter(&scope) else { return Ok(None); };
        if record.recovery_enrollment_closed { return Ok(Some(record)); }
        if record.writer_pool().is_none() || record.serving_residences.is_none()
            || record.writer_handoff_pin.is_some() || record.application_retirement_requested
        {
            return Ok(None);
        }
        record.epoch = record.epoch.checked_add(1).ok_or_else(install_conflict)?;
        record.recovery_enrollment_closed = true;
        record.holder = None;
        record.resident_idle = None;
        record.placement_move = None;
        record.completed_application_checkpoint = None;
        let version = record.version;
        match directory.replace_deployment(record, version).await {
            ReplaceOutcome::Applied(record) => {
                tracing::info!(target: "rtdb::recovery", operation_id = %order.operation_id,
                    outstanding = record.serving_residences.as_ref().map_or(0, Vec::len), "Source drain fenced enrollment");
                return Ok(Some(record));
            }
            ReplaceOutcome::Refused(error) => return Err(error),
            ReplaceOutcome::Conflict(_) | ReplaceOutcome::Unknown(_) => (),
        }
    }
    Err(placement_unavailable())
}

fn placement_unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/recovery-placement",
        "The recovery's exact destination placement is unavailable")
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use rtdb_directory::MemoryDirectory;

    use super::*;

    #[tokio::test]
    async fn recovery_source_fence_retains_capacity_and_only_accepts_residence_removals() {
        use rtdb_directory::{MemberId, ServingResidence};
        let directory = MemoryDirectory::default();
        let mut record = DeploymentRecord::new("source", "org", 0);
        record.install_attempt = Some(NonZeroU64::MIN);
        record.holder = Some(MemberId("holder".into()));
        let member = ServingResidence { instance: Uuid::new_v4(), control_address: "127.0.0.1:8001".into() };
        record.serving_residences = Some(vec![member.clone()]);
        let original = directory.admit_deployment(record, 1).await.unwrap();
        let order = HostedRecoveryOrder {
            predecessor: rtdb_server::multi::activation::Binding { incarnation: Uuid::new_v4(), revision: 1 },
            operation_id: Uuid::new_v4(),
        };
        let scope = |record: &DeploymentRecord| record.id == original.id && record.regional_placement == original.regional_placement;
        let fenced = fence_source_enrollment(&directory, "source", order, scope).await.unwrap().unwrap();
        assert_eq!(fence_source_enrollment(&directory, "source", order, scope).await.unwrap(), Some(fenced.clone()));
        assert_eq!(fenced.epoch, original.epoch + 1);
        assert_eq!(fenced.lifecycle, original.lifecycle);
        assert_eq!(fenced.holder, None);
        assert_eq!(fenced.writer_pool(), None);
        assert_eq!(fenced.serving_residences.as_deref(), Some(&[member.clone()][..]));
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 1);
        let mut stale = fenced.clone();
        stale.recovery_enrollment_closed = false;
        assert!(matches!(directory.replace_deployment(stale, fenced.version).await, ReplaceOutcome::Refused(_)));
        let mut regrown = fenced.clone();
        regrown.serving_residences.as_mut().unwrap().push(ServingResidence { instance: Uuid::new_v4(), ..member });
        assert!(matches!(directory.replace_deployment(regrown, fenced.version).await, ReplaceOutcome::Refused(_)));
        let mut drained = fenced.clone();
        drained.serving_residences.as_mut().unwrap().clear();
        assert!(directory.replace_deployment(drained, fenced.version).await.applied().is_some());
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 1);

        let mut unknown = DeploymentRecord::new("unknown", "org", 0);
        unknown.install_attempt = Some(NonZeroU64::MIN);
        let unknown = directory.admit_deployment(unknown, 2).await.unwrap();
        assert_eq!(fence_source_enrollment(&directory, "unknown", order, |_| true).await.unwrap(), None);
        assert_eq!(directory.deployment_by_name("unknown").await.unwrap(), Some(unknown));
    }
}
