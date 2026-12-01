use std::{num::NonZeroU64, time::Duration};

#[cfg(unix)]
use tokio_util::sync::CancellationToken;

use rtdb_directory::{DeploymentRecord, Directory, Lifecycle, RecoveryStandby, ReplaceOutcome, StorageNamespaces};
use rtdb_server::multi::activation::{HostedDurability, HostedRecoveryOrder, HostedRecoveryPlacement, HostedRecoverySource,
    HostedReservation, HostedSourceDrainWork};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

use super::{CellApplication, install_conflict, same_installation};
#[cfg(unix)]
use crate::control::{self, ControlKey, Request};

impl CellApplication {
    pub(crate) fn expire_prepared_checkpoints(&self) {
        self.prepared_checkpoints.expire();
    }

    pub(crate) async fn prewarm_recovery(
        &self, record: &DeploymentRecord, order: HostedRecoveryOrder, offer: &rtdb_db::PreparedCheckpointOffer,
    ) -> Result<()> {
        let standby = record.recovery_standby.filter(|standby| standby.operation == order.operation_id)
            .ok_or_else(placement_unavailable)?;
        if record.lifecycle != Lifecycle::Restoring || record.holder.is_some() { return Err(placement_unavailable()); }
        let namespaces = record.storage_namespaces.ok_or_else(placement_unavailable)?;
        let reservation = HostedReservation {
            installation: record.id.parse().map_err(|_| install_conflict())?,
            org: record.org.clone(),
            attempt: record.install_attempt.ok_or_else(placement_unavailable)?,
        };
        let media = HostedDurability::new(self.journal.anchor(), namespaces.objects, namespaces.keys)?;
        self.authority.require_recovery_warm(&record.name, &reservation, order, standby.selection, offer.incarnation(), media).await?;
        let io = rtdb_storage::IoRegion::new();
        let warmed = async {
            let store = self.objects(Some(&record.name), io.clone()).await?;
            self.prepared_checkpoints.warm(offer, store.as_ref(), self.kms.as_ref()).await
        }.await;
        io.close_and_wait().await;
        warmed
    }

    pub(crate) async fn prepare_recovery(
        &self, directory: &dyn Directory, name: &str, org: &str, installation: Uuid, order: HostedRecoveryOrder, capacity: u64,
    ) -> Result<()> {
        let namespaces = self.storage_namespaces().await?;
        let media = HostedDurability::new(self.journal.anchor(), namespaces.objects, namespaces.keys)?;
        let placement = self.authority.prepare_hosted_recovery_placement(name, installation, org, order, &self.journal, media).await?;
        let request = standby_record(name, namespaces, order, &placement)?;
        reserve_standby(directory, request, capacity, placement.published.is_some()).await?;
        let confirmed = self.authority.record_hosted_standby(name, order, &placement, media).await?;
        if let Some(binding) = confirmed.published {
            self.rearm_application_checkpoint(directory, namespaces, name, binding).await?;
        }
        Ok(())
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

    pub(crate) async fn release_recovery(
        &self, directory: &dyn Directory, name: &str, org: &str, installation: Uuid, order: HostedRecoveryOrder,
    ) -> Result<()> {
        let Some(placement) = self.authority.abandoned_hosted_recovery_placement(name, installation, org, order).await? else {
            return Ok(());
        };
        let namespaces = self.retirement_namespaces().await?;
        placement.require_durability(HostedDurability::new(self.journal.anchor(), namespaces.objects, namespaces.keys)?)?;
        let request = standby_record(name, namespaces, order, &placement)?;
        release_standby(directory, request).await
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

fn standby_record(
    name: &str, namespaces: StorageNamespaces, order: HostedRecoveryOrder, placement: &HostedRecoveryPlacement,
) -> Result<DeploymentRecord> {
    let reservation = &placement.reservation;
    let mut record = crate::admin::installation_record(reservation.installation, name, &reservation.org)?;
    record.install_attempt = Some(reservation.attempt);
    record.serving_residences = Some(Vec::new());
    record.storage_namespaces = Some(namespaces);
    record.lifecycle = Lifecycle::Restoring;
    record.recovery_standby = Some(RecoveryStandby {
        selection: placement.selection.ok_or_else(placement_unavailable)?,
        operation: order.operation_id,
    });
    Ok(record)
}

fn placement_unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/recovery-placement",
        "The recovery's exact destination placement is unavailable")
}

async fn reserve_standby(directory: &dyn Directory, request: DeploymentRecord, capacity: u64, published: bool) -> Result<()> {
    let standby = request.recovery_standby.ok_or_else(placement_unavailable)?;
    let mut observed = directory.deployment_by_name(&request.name).await?;
    for _ in 0..8 {
        let Some(mut current) = observed.take() else {
            if published { return Err(placement_unavailable()); }
            match directory.admit_deployment(request.clone(), capacity).await {
                Ok(_) => return Ok(()),
                Err(error) => observed = Some(directory.deployment_by_name(&request.name).await?.ok_or(error)?),
            }
            continue;
        };
        if !same_installation(&request, &current) || current.regional_placement.is_some() {
            return Err(install_conflict());
        }
        if current.recovery_standby == Some(standby) {
            return match current.lifecycle {
                Lifecycle::Restoring if current.holder.is_none() => Ok(()),
                Lifecycle::Live | Lifecycle::Quarantined if published => Ok(()),
                _ => Err(install_conflict()),
            };
        }
        if published || current.lifecycle != Lifecycle::Vacant || current.application_retirement_requested
            || current.recovery_standby.is_some_and(|prior| prior.selection >= standby.selection)
        {
            return Err(install_conflict());
        }
        current.recovery_standby = Some(standby);
        current.serving_residences = Some(Vec::new());
        current.recovery_enrollment_closed = false;
        current.lifecycle = Lifecycle::Restoring;
        let version = current.version;
        match directory.admit_replacement(current, version, capacity).await {
            ReplaceOutcome::Applied(_) => return Ok(()),
            ReplaceOutcome::Conflict(current) => { observed = current; continue; }
            ReplaceOutcome::Refused(error) => return Err(error),
            ReplaceOutcome::Unknown(_) => (),
        }
        observed = directory.deployment_by_name(&request.name).await?;
    }
    Err(placement_unavailable())
}

async fn release_standby(directory: &dyn Directory, mut request: DeploymentRecord) -> Result<()> {
    let standby = request.recovery_standby.ok_or_else(placement_unavailable)?;
    request.lifecycle = Lifecycle::Vacant;
    let mut observed = directory.deployment_by_name(&request.name).await?;
    for _ in 0..8 {
        let Some(mut current) = observed.take() else {
            // The vacant row prevents an in-flight prepare from reserving an abandoned selection.
            match directory.create_deployment(request.clone()).await {
                Ok(_) => return Ok(()),
                Err(error) => observed = Some(directory.deployment_by_name(&request.name).await?.ok_or(error)?),
            }
            continue;
        };
        if !same_installation(&request, &current) { return Err(install_conflict()); }
        if current.recovery_standby.is_some_and(|prior| prior.selection > standby.selection)
            || current.recovery_standby == Some(standby) && current.lifecycle == Lifecycle::Vacant
        {
            return Ok(());
        }
        if current.regional_placement.is_some() || current.holder.is_some() || current.application_retirement_requested
            || !(current.lifecycle == Lifecycle::Restoring && current.recovery_standby == Some(standby)
                || current.lifecycle == Lifecycle::Vacant && current.recovery_standby.is_none_or(|prior| prior.selection < standby.selection))
        {
            return Err(install_conflict());
        }
        if current.recovery_standby != Some(standby) {
            current.recovery_enrollment_closed = false;
        }
        current.recovery_standby = Some(standby);
        current.lifecycle = Lifecycle::Vacant;
        let version = current.version;
        match directory.replace_deployment(current, version).await {
            ReplaceOutcome::Applied(_) => return Ok(()),
            ReplaceOutcome::Conflict(current) => { observed = current; continue; }
            ReplaceOutcome::Refused(error) => return Err(error),
            ReplaceOutcome::Unknown(_) => (),
        }
        observed = directory.deployment_by_name(&request.name).await?;
    }
    Err(placement_unavailable())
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

    #[tokio::test]
    async fn recovery_standby_charges_once_and_abandonment_fences_late_retries() {
        let directory = MemoryDirectory::default();
        let mut request = crate::admin::installation_record(Uuid::new_v4(), "shop", "acme").unwrap();
        request.install_attempt = Some(NonZeroU64::MIN);
        request.storage_namespaces = Some(StorageNamespaces { objects: Uuid::new_v4(), keys: [1; 32] });
        request.lifecycle = Lifecycle::Restoring;
        request.recovery_standby = Some(RecoveryStandby { selection: NonZeroU64::MIN, operation: Uuid::new_v4() });

        let mut filler = directory.create_deployment(DeploymentRecord::new("occupied", "acme", 0)).await.unwrap();
        assert_eq!(reserve_standby(&directory, request.clone(), 1, false).await.unwrap_err().code, "rtdb.multi/cell-full");
        assert!(directory.deployment_by_name(&request.name).await.unwrap().is_none());
        filler.lifecycle = Lifecycle::Vacant;
        let version = filler.version;
        assert!(directory.replace_deployment(filler, version).await.applied().is_some());

        reserve_standby(&directory, request.clone(), 1, false).await.unwrap();
        let reserved = directory.deployment_by_name(&request.name).await.unwrap().unwrap();
        assert!(reserved.holder.is_none());
        reserve_standby(&directory, request.clone(), 1, false).await.unwrap();
        assert_eq!(directory.deployment_by_name(&request.name).await.unwrap(), Some(reserved));
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 1);
        release_standby(&directory, request.clone()).await.unwrap();
        release_standby(&directory, request.clone()).await.unwrap();
        assert!(reserve_standby(&directory, request.clone(), 1, false).await.is_err());
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 0);

        let mut next = request.clone();
        next.recovery_standby = Some(RecoveryStandby { selection: NonZeroU64::new(2).unwrap(), operation: Uuid::new_v4() });
        reserve_standby(&directory, next.clone(), 1, false).await.unwrap();
        release_standby(&directory, request).await.unwrap();
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 1);
        let mut published = directory.deployment_by_name(&next.name).await.unwrap().unwrap();
        assert_eq!(published.recovery_standby, next.recovery_standby);
        published.lifecycle = Lifecycle::Live;
        let version = published.version;
        assert!(directory.replace_deployment(published, version).await.applied().is_some());
        reserve_standby(&directory, next.clone(), 1, true).await.unwrap();
        assert!(release_standby(&directory, next).await.is_err());
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 1);
    }

    #[tokio::test]
    async fn recovery_standby_cancellation_precedes_a_delayed_insert() {
        let directory = MemoryDirectory::default();
        let mut request = crate::admin::installation_record(Uuid::new_v4(), "shop", "acme").unwrap();
        request.install_attempt = Some(NonZeroU64::MIN);
        request.storage_namespaces = Some(StorageNamespaces { objects: Uuid::new_v4(), keys: [1; 32] });
        request.lifecycle = Lifecycle::Restoring;
        request.recovery_standby = Some(RecoveryStandby { selection: NonZeroU64::MIN, operation: Uuid::new_v4() });
        release_standby(&directory, request.clone()).await.unwrap();
        assert!(directory.admit_deployment(request.clone(), 1).await.is_err());
        assert!(reserve_standby(&directory, request, 1, false).await.is_err());
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 0);
    }
}
