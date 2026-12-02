use rtdb_directory::{DeploymentRecord, Directory, Lifecycle, ReplaceOutcome, StorageNamespaces};
use rtdb_server::multi::{AliasArchivePlacement, AliasDestination};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

pub struct ArchiveAliasAdmission<'a> {
    pub directory: &'a dyn Directory,
    pub capacity: u64,
}

#[async_trait::async_trait]
impl AliasArchivePlacement for ArchiveAliasAdmission<'_> {
    async fn reserve(&self, destination: &AliasDestination, published: bool) -> Result<()> {
        let mut wanted = super::super::admin::installation_record(destination.installation, &destination.name, &destination.organization)?;
        wanted.install_attempt = Some(destination.attempt);
        wanted.storage_namespaces = Some(namespaces(destination));
        wanted.lifecycle = Lifecycle::Restoring;
        wanted.serving_residences = Some(Vec::new());
        let current = match self.directory.deployment_by_name(&destination.name).await? {
            Some(current) => current,
            None if published => return Err(placement_changed()),
            None => match self.directory.admit_archive_alias(wanted, self.capacity, destination.attempt).await {
                Ok(current) => current,
                Err(error) => self.directory.deployment_by_name(&destination.name).await?.ok_or(error)?,
            },
        };
        exact_placement(&current, destination, published)
    }

    async fn publish(&self, destination: &AliasDestination) -> Result<()> {
        for _ in 0..8 {
            let mut current = self.directory.deployment_by_name(&destination.name).await?.ok_or_else(placement_changed)?;
            exact_placement(&current, destination, true)?;
            if current.lifecycle != Lifecycle::Restoring { return Ok(()); }
            current.lifecycle = Lifecycle::Live;
            let version = current.version;
            match self.directory.replace_deployment(current, version).await {
                ReplaceOutcome::Applied(_) => return Ok(()),
                ReplaceOutcome::Refused(error) => return Err(error),
                ReplaceOutcome::Conflict(_) | ReplaceOutcome::Unknown(_) => (),
            }
        }
        Err(placement_changed())
    }
}

fn namespaces(destination: &AliasDestination) -> StorageNamespaces {
    StorageNamespaces { objects: destination.object_namespace, keys: destination.key_namespace }
}

fn exact_placement(record: &DeploymentRecord, destination: &AliasDestination, published: bool) -> Result<()> {
    let eligible = match record.lifecycle {
        Lifecycle::Restoring => record.holder.is_none(),
        Lifecycle::Live | Lifecycle::Quarantined => published,
        _ => false,
    };
    if record.id != destination.installation.to_string() || record.name != destination.name
        || record.org != destination.organization || record.install_attempt != Some(destination.attempt)
        || record.storage_namespaces != Some(namespaces(destination)) || record.application_retirement_requested
        || record.regional_placement.is_some() || record.recovery_standby.is_some()
        || !eligible
    {
        return Err(placement_changed());
    }
    Ok(())
}

fn placement_changed() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/archive-alias-placement", "The archive requires the exact fresh alias and reserved placement")
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use rtdb_directory::MemoryDirectory;
    use uuid::Uuid;

    use super::*;

    #[tokio::test]
    async fn an_archive_alias_reserves_capacity_and_retries_the_same_installation() {
        let directory = MemoryDirectory::new();
        let placement = ArchiveAliasAdmission { directory: directory.as_ref(), capacity: 1 };
        let target = AliasDestination {
            name: "archive".into(), installation: Uuid::new_v4(), organization: "acme".into(),
            attempt: NonZeroU64::MIN, object_namespace: Uuid::new_v4(), key_namespace: [9; 32],
        };
        let mut filler = directory.create_deployment(DeploymentRecord::new("filler", "acme", 0)).await.unwrap();
        let closed = AliasDestination { name: "closed".into(), installation: Uuid::new_v4(), ..target.clone() };
        let fleet = DeploymentRecord::new(&closed.name, &closed.organization, 0);
        assert_eq!(directory.admit_fleet_deployment(fleet, 1, closed.attempt).await.unwrap_err().code, "rtdb.multi/cell-admission-closed");
        assert_eq!(placement.reserve(&target, false).await.unwrap_err().code, "rtdb.multi/cell-full");
        assert!(!directory.fleet_creation_closed(&target.name, target.attempt).await.unwrap());
        assert!(directory.deployment_by_name(&target.name).await.unwrap().is_none());
        filler.lifecycle = Lifecycle::Vacant;
        let version = filler.version;
        directory.replace_deployment(filler, version).await.applied().unwrap();
        assert_eq!(placement.reserve(&closed, false).await.unwrap_err().code, "rtdb.multi/cell-admission-closed");
        assert!(directory.fleet_creation_closed(&closed.name, closed.attempt).await.unwrap());
        placement.reserve(&target, false).await.unwrap();
        let staged = directory.deployment_by_name(&target.name).await.unwrap().unwrap();
        assert_eq!(staged.lifecycle, Lifecycle::Restoring);
        assert!(staged.holder.is_none());
        let conflict = AliasDestination { installation: Uuid::new_v4(), ..target.clone() };
        assert!(placement.reserve(&conflict, false).await.is_err());
        assert!(placement.publish(&conflict).await.is_err());
        placement.reserve(&target, false).await.unwrap();
        placement.publish(&target).await.unwrap();
        assert!(placement.reserve(&target, false).await.is_err());
        placement.reserve(&target, true).await.unwrap();
        placement.publish(&target).await.unwrap();
        let live = directory.deployment_by_name(&target.name).await.unwrap().unwrap();
        assert_eq!(live.lifecycle, Lifecycle::Live);
        assert_eq!(live.version, staged.version + 1);
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 1);
    }
}
