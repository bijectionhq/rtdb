use std::{collections::BTreeMap, num::NonZeroU64, sync::Arc};

use rtdb_crypt::{Generation, Kms};
use rtdb_directory::{
    DeploymentRecord, Directory, DisposalReceipt, Lifecycle, ServingInventory, StorageNamespaces,
    now_ms,
};
use rtdb_node::{Clock, SystemClock};
use rtdb_server::{
    config::{JournalFile, NodeConfiguration},
    multi::{
        activation::{ActivationAuthority, Binding, HostedDisposalPlan},
        root_stream::{BindingKey, connect_reader_binding},
    },
};
use rtdb_storage::{IoRegion, ObjectKey, ObjectStore};
use rtdb_stream_journal::{Journal, JournalError, Lsn};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

use super::{CellApplication, application_keys, namespaces};
use crate::{
    admin,
    deployment::{CellStorage, existing_storage_namespace},
};

pub(crate) enum NativeDisposal {
    Scheduled(NonZeroU64),
    Disposed {
        epoch: NonZeroU64,
        receipt: Box<DisposalReceipt>,
    },
}

impl CellApplication {
    pub(crate) async fn connect_reaper(
        binding: &JournalFile,
        settings: &NodeConfiguration,
        storage: CellStorage,
    ) -> Result<Self> {
        let kms = application_keys(settings)?;
        let authority = ActivationAuthority::for_bound_cell_operator(binding).await?;
        let (journal, root) = connect_reader_binding(binding).await?;
        Ok(Self {
            journal,
            root,
            authority,
            kms,
            storage,
            apple_sync: settings.apple_sync,
        })
    }

    pub(crate) async fn schedule_disposal(
        &self,
        directory: &dyn Directory,
        name: &str,
        org: &str,
        id: Uuid,
    ) -> Result<NativeDisposal> {
        let binding = installation_binding(id);
        let Some(record) = directory.deployment_by_name(name).await? else {
            let namespaces = self.storage_namespaces().await?;
            let reserved = reserve_disposal(directory, name, org, id, namespaces).await?;
            let epoch = NonZeroU64::new(reserved.epoch).ok_or_else(identity)?;
            let epoch = self
                .authority
                .schedule_retirement(name, binding, epoch)
                .await?;
            return disposal_status(reserved, epoch);
        };
        let namespaces = self.retirement_namespaces().await?;
        require_installation(&record, id, org, namespaces)?;
        if record.lifecycle == Lifecycle::Deleted {
            let epoch = self
                .authority
                .scheduled_retirement(name, binding)
                .await?
                .ok_or_else(identity)?;
            return disposal_status(record, epoch);
        }
        let epoch = match record.lifecycle {
            Lifecycle::Deleting => NonZeroU64::new(record.epoch),
            Lifecycle::Live | Lifecycle::Quarantined => {
                require_settled_placement(&record)?;
                record.epoch.checked_add(1).and_then(NonZeroU64::new)
            }
            _ => return Err(identity()),
        }
        .ok_or_else(identity)?;
        let epoch = self
            .authority
            .schedule_retirement(name, binding, epoch)
            .await?;
        let reserved = reserve_disposal(directory, name, org, id, namespaces).await?;
        disposal_status(reserved, epoch)
    }

    pub(crate) async fn inspect_disposal(
        &self,
        directory: &dyn Directory,
        name: &str,
        org: &str,
        id: Uuid,
    ) -> Result<Option<NativeDisposal>> {
        let Some(record) = directory.deployment_by_name(name).await? else {
            return Ok(None);
        };
        let namespaces = self.retirement_namespaces().await?;
        require_installation(&record, id, org, namespaces)?;
        self.authority
            .scheduled_retirement(name, installation_binding(id))
            .await?
            .map(|epoch| disposal_status(record, epoch))
            .transpose()
    }

    pub(super) async fn resume_disposal(
        &self,
        directory: &dyn Directory,
        record: &DeploymentRecord,
        namespaces: StorageNamespaces,
    ) -> Result<bool> {
        let id = Uuid::parse_str(&record.id).map_err(|_| identity())?;
        if require_installation(record, id, &record.org, namespaces).is_err() {
            return Ok(false);
        }
        if record.lifecycle == Lifecycle::Deleting {
            self.finish_disposal(directory, record).await?;
            return Ok(true);
        }
        if self
            .authority
            .scheduled_retirement(&record.name, installation_binding(id))
            .await?
            .is_some()
        {
            reserve_disposal(directory, &record.name, &record.org, id, namespaces).await?;
            return Ok(true);
        }
        Ok(false)
    }

    async fn finish_disposal(
        &self,
        directory: &dyn Directory,
        record: &DeploymentRecord,
    ) -> Result<()> {
        let id = Uuid::parse_str(&record.id).map_err(|_| identity())?;
        let binding = installation_binding(id);
        let scheduled = self
            .authority
            .schedule_retirement(
                &record.name,
                binding,
                NonZeroU64::new(record.epoch).ok_or_else(identity)?,
            )
            .await?;
        let io = IoRegion::new();
        let settled = async {
            let store = self.objects(io.clone()).await?;
            let vault = self.kms.recovery_vault_identity().await?;
            let objects = existing_storage_namespace(store.as_ref())
                .await?
                .ok_or_else(identity)?;
            require_installation(record, id, &record.org, namespaces(objects, vault))?;
            let plan = self
                .disposal_plan(record, binding, scheduled, store.clone())
                .await?;
            let (stream, generation, terminal) = match plan {
                HostedDisposalPlan::Uncommissioned { stream } => (stream, 1, None),
                HostedDisposalPlan::Commissioned {
                    stream,
                    terminal,
                    generation,
                } => (Some(stream), generation, Some(terminal)),
            };
            let key = BindingKey::Incarnation {
                incarnation: binding.incarnation,
            };
            if self.root.lookup(&key).await? != stream {
                return Err(identity());
            }
            if let (Some(stream), Some(terminal)) = (stream, terminal) {
                match self.journal.head(stream).await {
                    Ok(head) if head == terminal => {}
                    Ok(_) => return Err(identity()),
                    Err(JournalError::Deleted) => {}
                    Err(error) => return Err(journal_error(error)),
                }
            }
            let generation = Generation {
                database: binding.incarnation,
                number: generation,
            };
            let mut generations = self
                .kms
                .provisioned_generations(vault, binding.incarnation)
                .await?;
            if !generations.contains(&generation) {
                if terminal.is_some() {
                    return Err(identity());
                }
                self.kms.create(generation).await?;
                generations = self
                    .kms
                    .provisioned_generations(vault, binding.incarnation)
                    .await?;
                if !generations.contains(&generation) {
                    return Err(identity());
                }
            }
            self.kms
                .require_generation_retirement(vault, &generations, 0)
                .await?;
            let serving_inventory = self
                .purge_application(binding.incarnation, store.as_ref())
                .await?;
            let serving_prefix_observed_empty_at_ms = now_ms();
            if self
                .kms
                .provisioned_generations(vault, binding.incarnation)
                .await?
                != generations
            {
                return Err(pending(
                    "The application key inventory changed during object disposal",
                ));
            }
            self.kms
                .require_generation_retirement(vault, &generations, 0)
                .await?;
            for &generation in &generations {
                self.kms.retire(generation, 0).await?;
            }
            for &generation in &generations {
                self.kms.destroy(generation).await?;
                if !self.kms.generation_destroyed(generation).await? {
                    return Err(pending(
                        "The application key destruction has not been observed",
                    ));
                }
            }
            if self
                .kms
                .provisioned_generations(vault, binding.incarnation)
                .await?
                != generations
            {
                return Err(pending(
                    "The application key inventory changed during withdrawal",
                ));
            }
            let key_withdrawn_at_ms = now_ms().max(serving_prefix_observed_empty_at_ms);
            if let Some(stream) = stream {
                match self.journal.delete(stream).await {
                    Ok(()) | Err(JournalError::Deleted) | Err(JournalError::Unavailable) => {}
                    Err(JournalError::NotFound) if terminal.is_none() => {}
                    Err(error) => return Err(journal_error(error)),
                }
                match self.journal.head(stream).await {
                    Err(JournalError::Deleted) => {}
                    Err(JournalError::NotFound) if terminal.is_none() => {}
                    Ok(_) => {
                        return Err(pending(
                            "The permanent application stream deletion has not been observed",
                        ));
                    }
                    Err(error) => return Err(journal_error(error)),
                }
            }
            let journals_retired_at_ms = now_ms().max(key_withdrawn_at_ms);
            let serving_inventory = self
                .purge_application(binding.incarnation, store.as_ref())
                .await?;
            let receipt = DisposalReceipt {
                deployment: record.id.clone(),
                incarnation: record.incarnation,
                epoch: record.epoch,
                journals: Default::default(),
                journals_retired_at_ms,
                key_withdrawn_at_ms,
                serving_prefix_observed_empty_at_ms,
                serving_inventory,
            };
            admin::update_installation(directory, &record.id, |current| {
                if current.incarnation != record.incarnation
                    || current.epoch != record.epoch
                    || current.storage_namespaces != record.storage_namespaces
                {
                    return Err(identity());
                }
                match current.lifecycle {
                    Lifecycle::Deleted if current.disposal.is_some() => Ok(()),
                    Lifecycle::Deleting if current.disposal.is_none() => {
                        current.disposal = Some(Box::new(receipt.clone()));
                        current.lifecycle = Lifecycle::Deleted;
                        Ok(())
                    }
                    _ => Err(identity()),
                }
            })
            .await?;
            Ok(())
        }
        .await;
        io.close_and_wait().await;
        settled
    }

    async fn disposal_plan(
        &self,
        record: &DeploymentRecord,
        binding: Binding,
        scheduled: NonZeroU64,
        store: Arc<dyn ObjectStore>,
    ) -> Result<HostedDisposalPlan> {
        let evidence = self
            .authority
            .inspect_disposal_source(&record.name, binding, &self.journal, &self.root)
            .await?;
        if let Some(plan) = evidence.plan {
            return Ok(plan);
        }
        self.authority
            .drain_hosted_disposal(&record.name, binding)
            .await?;
        let work = match evidence.stream {
            None => {
                let initial = Generation {
                    database: binding.incarnation,
                    number: 1,
                };
                match self.kms.check_readable(initial).await {
                    Err(error) if error.code == "rtdb.crypt/unknown-generation" => {}
                    _ => {
                        return Err(pending(
                            "The application key vault has evidence of a journal binding",
                        ));
                    }
                }
                HostedDisposalPlan::Uncommissioned { stream: None }
            }
            Some(stream) => match self.journal.head(stream).await {
                Ok(Lsn(0)) | Err(JournalError::NotFound) => HostedDisposalPlan::Uncommissioned {
                    stream: Some(stream),
                },
                Err(error) => return Err(journal_error(error)),
                Ok(head) => {
                    let database = self.database_for_maintenance(
                        &record.name,
                        binding.incarnation,
                        stream,
                        store.clone(),
                    )?;
                    database.check_activation_scope(head).await?;
                    self.authority
                        .commission_bound_application(
                            &record.name,
                            binding,
                            &self.journal,
                            &self.root,
                        )
                        .await?;
                    let cut = self
                        .authority
                        .seal_bound_retirement(
                            &record.name,
                            binding,
                            scheduled,
                            &self.journal,
                            &self.root,
                        )
                        .await?;
                    let readback = Box::pin(database.inspect_retirement_cut(cut)).await?;
                    HostedDisposalPlan::Commissioned {
                        stream,
                        terminal: readback.cut().through,
                        generation: readback.generation().number,
                    }
                }
            },
        };
        self.authority
            .authorize_hosted_disposal(&record.name, binding, work)
            .await?;
        Ok(work)
    }

    async fn purge_application(
        &self,
        incarnation: Uuid,
        store: &dyn ObjectStore,
    ) -> Result<ServingInventory> {
        let prefixes = [
            ObjectKey::new(format!("db/{incarnation}"))?,
            ObjectKey::new(format!("~rtdb-v1/{}", incarnation.simple()))?,
        ];
        match &self.storage {
            CellStorage::Local { .. } => {
                for prefix in &prefixes {
                    for object in store.list(Some(prefix)).await? {
                        if !object.key.is_under(prefix) {
                            return Err(identity());
                        }
                        store.delete(&object.key).await?;
                    }
                    if !store.list(Some(prefix)).await?.is_empty() {
                        return Err(pending("The application storage prefix is still occupied"));
                    }
                }
                Ok(ServingInventory::LocalDirectory)
            }
            CellStorage::S3 { config } => {
                let inventory = config
                    .versioned_inventory(&ObjectKey::new("multi")?, &BTreeMap::new())
                    .await?;
                for prefix in &prefixes {
                    inventory.purge(prefix).await?;
                    if !store.list(Some(prefix)).await?.is_empty() {
                        return Err(pending("The application storage prefix is still occupied"));
                    }
                }
                Ok(ServingInventory::S3VersionsAndUploads)
            }
        }
    }
}

async fn reserve_disposal(
    directory: &dyn Directory,
    name: &str,
    org: &str,
    id: Uuid,
    namespaces: StorageNamespaces,
) -> Result<DeploymentRecord> {
    if directory.deployment_by_name(name).await?.is_none() {
        let mut request = admin::installation_record(id, name, org)?;
        request.storage_namespaces = Some(namespaces);
        request.lifecycle = Lifecycle::Deleting;
        request.epoch = 1;
        match directory.create_deployment(request).await {
            Ok(accepted) => return Ok(accepted),
            Err(error) if directory.deployment_by_name(name).await?.is_none() => return Err(error),
            Err(_) => {}
        }
    }
    admin::update_installation(directory, &id.to_string(), |current| {
        require_installation(current, id, org, namespaces)?;
        if current.name != name {
            return Err(identity());
        }
        match current.lifecycle {
            Lifecycle::Deleting | Lifecycle::Deleted => Ok(()),
            Lifecycle::Live | Lifecycle::Quarantined => {
                require_settled_placement(current)?;
                current.epoch = current.epoch.checked_add(1).ok_or_else(identity)?;
                current.lifecycle = Lifecycle::Deleting;
                current.holder = None;
                Ok(())
            }
            _ => Err(identity()),
        }
    })
    .await
}

fn installation_binding(id: Uuid) -> Binding {
    Binding {
        incarnation: id,
        revision: 1,
    }
}

fn disposal_status(record: DeploymentRecord, epoch: NonZeroU64) -> Result<NativeDisposal> {
    match (record.lifecycle, record.disposal) {
        (Lifecycle::Deleted, Some(receipt)) => Ok(NativeDisposal::Disposed { epoch, receipt }),
        (Lifecycle::Live | Lifecycle::Quarantined | Lifecycle::Deleting, None) => {
            Ok(NativeDisposal::Scheduled(epoch))
        }
        _ => Err(identity()),
    }
}

fn require_settled_placement(record: &DeploymentRecord) -> Result<()> {
    let now = now_ms();
    if record.move_from.is_some()
        || record.active_move(now).is_some()
        || record.has_live_suffix_pins(now)
    {
        return Err(pending(
            "The application placement or retained suffix is still in use",
        ));
    }
    Ok(())
}

fn require_installation(
    record: &DeploymentRecord,
    id: Uuid,
    org: &str,
    namespaces: StorageNamespaces,
) -> Result<()> {
    if record.id == id.to_string()
        && record.org == org
        && record.lineage == record.id
        && record.incarnation == 1
        && record.parent.is_none()
        && record.storage_namespaces == Some(namespaces)
        && record.ensemble.is_empty()
        && record.linearizable_reads
    {
        Ok(())
    } else {
        Err(identity())
    }
}

pub(super) fn identity() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.multi/application-disposal-identity",
        "The disposal must name the exact native installation",
    )
}

fn pending(message: &'static str) -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Busy,
        "rtdb.multi/application-disposal-pending",
        message,
    )
}

fn journal_error(error: JournalError) -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb.multi/application-disposal-journal",
        error.to_string(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn native_disposal_reserves_exact_ownership_and_fences_the_assigned_epoch_once() {
        let directory = rtdb_directory::MemoryDirectory::new();
        let id = Uuid::new_v4();
        let namespaces = StorageNamespaces {
            objects: Uuid::new_v4(),
            keys: [7; 32],
        };
        let mut record = admin::installation_record(id, "tenant", "team").unwrap();
        record.storage_namespaces = Some(namespaces);
        record.holder = Some(rtdb_directory::MemberId("node".into()));
        let record = directory.create_deployment(record).await.unwrap();
        assert!(
            reserve_disposal(directory.as_ref(), "tenant", "other", id, namespaces)
                .await
                .is_err()
        );
        for other in [
            StorageNamespaces {
                objects: Uuid::new_v4(),
                ..namespaces
            },
            StorageNamespaces {
                keys: [8; 32],
                ..namespaces
            },
        ] {
            assert!(
                reserve_disposal(directory.as_ref(), "tenant", "team", id, other)
                    .await
                    .is_err()
            );
        }
        let disposed = reserve_disposal(directory.as_ref(), "tenant", "team", id, namespaces)
            .await
            .unwrap();
        assert_eq!(disposed.lifecycle, Lifecycle::Deleting);
        assert!(disposed.holder.is_none());
        assert_eq!(disposed.epoch, record.epoch + 1);
        assert_eq!(
            reserve_disposal(directory.as_ref(), "tenant", "team", id, namespaces)
                .await
                .unwrap()
                .epoch,
            disposed.epoch
        );
    }

    #[tokio::test]
    async fn native_disposal_of_a_vacant_name_reserves_its_installation() {
        let directory = rtdb_directory::MemoryDirectory::new();
        let id = Uuid::new_v4();
        let namespaces = StorageNamespaces {
            objects: Uuid::new_v4(),
            keys: [9; 32],
        };
        let reserved = reserve_disposal(directory.as_ref(), "tenant", "team", id, namespaces)
            .await
            .unwrap();
        assert_eq!(reserved.lifecycle, Lifecycle::Deleting);
        assert_eq!(reserved.storage_namespaces, Some(namespaces));
        assert!(
            reserve_disposal(
                directory.as_ref(),
                "tenant",
                "team",
                Uuid::new_v4(),
                namespaces
            )
            .await
            .is_err()
        );
    }
}
