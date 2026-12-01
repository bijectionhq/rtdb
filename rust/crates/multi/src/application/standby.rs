use rtdb_directory::{DeploymentRecord, Directory, Lifecycle, RecoveryStandby, ReplaceOutcome, StorageNamespaces};
use rtdb_server::multi::activation::{HostedDurability, HostedRecoveryOrder, HostedRecoveryPlacement};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

use super::{CellApplication, install_conflict, same_installation};

impl CellApplication {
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
