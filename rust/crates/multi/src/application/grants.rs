use std::sync::Arc;

use rtdb_directory::{DeploymentRecord, Directory, RegionalPlacement, ReplaceOutcome, ServingResidence};
use rtdb_types::Result;
use uuid::Uuid;

use super::not_held;

// Bound directory record growth if a slot repeatedly loses processes without
// evidence of release. An incomplete census always takes the expiry path.
const MAX_RESIDENCES: usize = 64;

pub(crate) struct ResidenceRegistration {
    directory: Arc<dyn Directory>,
    deployment: String,
    placement: Option<RegionalPlacement>,
    residence: ServingResidence,
}

impl ResidenceRegistration {
    pub(crate) async fn enroll(
        directory: Arc<dyn Directory>, claimed: &DeploymentRecord, control_address: String,
    ) -> Result<Option<Self>> {
        Self::register(directory, claimed, control_address, false).await
    }

    pub(crate) async fn enroll_warm(
        directory: Arc<dyn Directory>, claimed: &DeploymentRecord, control_address: String,
    ) -> Result<Option<Self>> {
        Self::register(directory, claimed, control_address, true).await
    }

    async fn register(
        directory: Arc<dyn Directory>, claimed: &DeploymentRecord, control_address: String, warm: bool,
    ) -> Result<Option<Self>> {
        let registration = Self {
            directory, deployment: claimed.id.clone(), placement: claimed.regional_placement,
            residence: ServingResidence { instance: Uuid::new_v4(), control_address },
        };
        for _ in 0..8 {
            let Some(mut record) = registration.directory.deployment(&claimed.id).await?.filter(|record| {
                record.slot_generation == claimed.slot_generation && record.epoch == claimed.epoch
                    && record.holder == claimed.holder && record.holder.is_some()
                    && record.regional_placement == claimed.regional_placement
                    && record.storage_namespaces == claimed.storage_namespaces && record.writer_pool().is_some()
                    && !record.recovery_enrollment_closed
            }) else { return Err(not_held()); };
            let Some(residences) = &mut record.serving_residences else { return Ok(None); };
            if residences.contains(&registration.residence) { return Ok(Some(registration)); }
            let tracked = residences.len() < MAX_RESIDENCES;
            if warm && !tracked { return Ok(None); }
            if tracked {
                residences.push(registration.residence.clone());
            } else {
                record.serving_residences = None;
            }
            let version = record.version;
            match registration.directory.replace_deployment(record, version).await {
                ReplaceOutcome::Applied(_) => return Ok(tracked.then_some(registration)),
                ReplaceOutcome::Refused(error) => return Err(error),
                ReplaceOutcome::Conflict(_) | ReplaceOutcome::Unknown(_) => (),
            }
        }
        Err(not_held())
    }

    pub(crate) fn instance(&self) -> Uuid { self.residence.instance }

    pub(crate) async fn recovery_fenced(&self) -> bool {
        self.directory.deployment(&self.deployment).await.ok().flatten().is_some_and(|record| {
            record.regional_placement == self.placement && record.recovery_enrollment_closed
                && record.serving_residences.is_some_and(|census| census.contains(&self.residence))
        })
    }

    pub(crate) async fn release(&self) -> Result<()> {
        for _ in 0..8 {
            let Some(mut record) = self.directory.deployment(&self.deployment).await?
                .filter(|record| record.regional_placement == self.placement) else { return Ok(()); };
            let Some(residences) = &mut record.serving_residences else { return Ok(()); };
            let Some(index) = residences.iter().position(|residence| residence == &self.residence) else { return Ok(()); };
            residences.remove(index);
            let version = record.version;
            match self.directory.replace_deployment(record, version).await {
                ReplaceOutcome::Applied(_) => return Ok(()),
                ReplaceOutcome::Refused(error) => return Err(error),
                ReplaceOutcome::Conflict(_) | ReplaceOutcome::Unknown(_) => (),
            }
        }
        Err(not_held())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_directory::{Lifecycle, MemberId, MemoryDirectory};

    #[tokio::test]
    async fn turnover_keeps_the_old_grant_until_that_exact_instance_releases() {
        let directory = MemoryDirectory::new();
        let mut row = DeploymentRecord::new("source", "owner", 0);
        row.epoch = 1;
        row.holder = Some(MemberId::fresh());
        row.serving_residences = Some(Vec::new());
        let first = directory.create_deployment(row).await.unwrap();
        let endpoint = "127.0.0.1:8080";
        let prior = ResidenceRegistration::enroll(directory.clone(), &first, endpoint.into()).await.unwrap().unwrap();
        let mut next = directory.deployment(&first.id).await.unwrap().unwrap();
        next.epoch += 1;
        next.holder = Some(MemberId::fresh());
        let version = next.version;
        let next = directory.replace_deployment(next, version).await.into_applied().unwrap().unwrap();
        let successor = ResidenceRegistration::enroll(directory.clone(), &next, endpoint.into()).await.unwrap().unwrap();
        let mut frozen = directory.deployment(&first.id).await.unwrap().unwrap();
        let enrolled = frozen.serving_residences.as_ref().unwrap();
        assert_eq!(enrolled.iter().map(|r| r.instance).collect::<Vec<_>>(), [prior.instance(), successor.instance()]);
        frozen.lifecycle = Lifecycle::Vacant;
        frozen.holder = None;
        let version = frozen.version;
        directory.replace_deployment(frozen, version).await.into_applied().unwrap().unwrap();
        assert!(ResidenceRegistration::enroll(directory.clone(), &next, endpoint.into()).await.is_err());
        successor.release().await.unwrap();
        successor.release().await.unwrap();
        let current = directory.deployment(&first.id).await.unwrap().unwrap();
        assert_eq!(current.serving_residences.unwrap()[0].instance, prior.instance());
        prior.release().await.unwrap();
        let current = directory.deployment(&first.id).await.unwrap().unwrap();
        assert_eq!(current.serving_residences, Some(Vec::new()));
    }
}
