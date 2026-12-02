use std::{collections::BTreeMap, num::NonZeroU64, sync::Arc};

use rtdb_crypt::{Generation, Kms};
use rtdb_directory::{
    DeploymentRecord, Directory, DisposalReceipt, Lifecycle, ServingInventory, StorageNamespaces,
    now_ms,
};
use rtdb_lineage::{ApplicationStream, SignedApplicationCut};
use rtdb_node::{Clock, SystemClock};
use rtdb_server::{
    config::{JournalFile, NodeConfiguration},
    multi::{
        activation::{ActivationAuthority, HostedDisposalPlan, HostedPredecessorHandoff, PredecessorRetirement},
        root_stream::connect_journal,
    },
};
use rtdb_storage::{IoRegion, ObjectKey, ObjectStore};
use rtdb_stream_journal::{Journal, JournalError, Lsn};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

use super::{CellApplication, application_keys, namespaces};
use crate::{admin, deployment::CellStorage};
use rtdb_server::multi::activation::read_storage_namespace;

mod decision;

pub(crate) enum NativeDisposal {
    Scheduled(NonZeroU64),
    Disposed {
        epoch: NonZeroU64,
        receipt: Box<DisposalReceipt>,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RetirementScope {
    Installation,
    Predecessor,
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct PoolSettlementRequest {
    pub name: String,
    pub organization: String,
    pub deployment_id: Uuid,
    pub authority: Uuid,
    pub activation_digest: [u8; 32],
    pub handoff: HostedPredecessorHandoff,
    pub pool_release: [u8; 32],
    pub journal_anchor: [u8; 32],
    pub journal_root: [u8; 16],
    pub replay_namespace: Uuid,
    pub vault_id: Uuid,
}

#[derive(serde::Serialize)]
pub struct PoolSettlementReceipt {
    pub custody_origin: Uuid,
    pub pool_release: [u8; 32],
    pub operation_id: Uuid,
    pub receipt_id: String,
}

struct ProviderDisposal {
    journals_retired_at_ms: i64,
    key_withdrawn_at_ms: i64,
    serving_prefix_observed_empty_at_ms: i64,
    serving_inventory: ServingInventory,
}

impl ProviderDisposal {
    fn receipt(self, record: &DeploymentRecord) -> DisposalReceipt {
        DisposalReceipt {
            deployment: record.id.clone(), incarnation: record.slot_generation, epoch: record.epoch,
            journals_retired_at_ms: self.journals_retired_at_ms, key_withdrawn_at_ms: self.key_withdrawn_at_ms,
            serving_prefix_observed_empty_at_ms: self.serving_prefix_observed_empty_at_ms, serving_inventory: self.serving_inventory,
        }
    }
}

impl CellApplication {
    pub(crate) async fn settle_pool_predecessor(
        request: PoolSettlementRequest, profile: &std::path::Path, binding: &JournalFile,
        vault: &std::path::Path, storage: CellStorage,
    ) -> Result<PoolSettlementReceipt> {
        if !profile.is_absolute() || !vault.is_absolute() || !matches!(storage, CellStorage::S3 { .. }) {
            return Err(identity());
        }
        let mut anchor = Vec::new();
        binding.anchor.write_to(&mut anchor).map_err(|_| identity())?;
        if ring::digest::digest(&ring::digest::SHA256, &anchor).as_ref() != request.journal_anchor
            || binding.root.0.to_be_bytes() != request.journal_root {
            return Err(identity());
        }
        let authority = ActivationAuthority::pool_custody_operator(profile, request.authority, request.activation_digest)?;
        let application = Self {
            journal: connect_journal(binding)?, authority,
            kms: Arc::new(rtdb_crypt::FileKms::open(vault, || SystemClock.now().0)?), storage,
            cached: None, apple_sync: rtdb_server::config::apple_sync(&|key| std::env::var(key).ok())?,
            object_io: rtdb_storage::IoLane::cell(), prepared_checkpoints: Arc::default(),
            application_grants: false,
            #[cfg(feature = "dst")]
            simulation: None,
        };
        let io = IoRegion::new();
        let result = application.dispose_pool_predecessor(&request, &io).await;
        io.close_and_wait().await;
        result
    }

    async fn dispose_pool_predecessor(&self, request: &PoolSettlementRequest, io: &Arc<IoRegion>) -> Result<PoolSettlementReceipt> {
        let store = self.objects(Some(&request.name), io.clone()).await?;
        let objects = read_storage_namespace(store.as_ref()).await?.ok_or_else(identity)?;
        let vault = self.kms.recovery_vault_identity().await?;
        if objects != request.replay_namespace || vault != request.vault_id { return Err(identity()); }
        let media = rtdb_server::multi::activation::HostedDurability::new(self.journal.anchor(), objects, namespaces(objects, vault).keys)?;
        let order = request.handoff;
        let source = self.authority.prepare_pool_predecessor(&request.name, request.deployment_id, &request.organization,
            order, &self.journal, media, request.pool_release).await?;
        let retirement = source.retirement();
        let custody_origin = source.custody_origin();
        let receipt = if let Some(receipt) = retirement.receipt {
            receipt
        } else {
            let plan = if let Some(plan) = retirement.plan {
                plan
            } else {
                let cut = self.authority.seal_pool_predecessor(&source, &self.journal).await?;
                let scope = rtdb_db::ActivationScope::for_cell(request.authority, &request.name, Some(custody_origin))?;
                let database = self.database_for_maintenance(order.predecessor.incarnation, cut.stream, scope, store.clone())?;
                database.check_activation_scope(cut.through).await?;
                let observed = Box::pin(database.inspect_retirement_cut(cut)).await?;
                self.authority.authorize_pool_predecessor_disposal(&source, observed).await?
            };
            self.settle_application_providers(plan.cut, plan.generation, store.as_ref(), vault).await?;
            // Every retry observes the same terminal providers. Wall-clock
            // observations stay outside this stable, signed receipt identity.
            let evidence = serde_json::to_vec(&(request, custody_origin, plan)).map_err(|_| identity())?;
            let mut sha = ring::digest::Context::new(&ring::digest::SHA256);
            sha.update(b"rtdb.multi/pool-predecessor-settlement/v1\0");
            sha.update(&evidence);
            let receipt = sha.finish().as_ref().try_into().expect("SHA-256 has 32 bytes");
            self.authority.publish_pool_predecessor_receipt(&source, receipt).await?;
            receipt
        };
        Ok(PoolSettlementReceipt { custody_origin, pool_release: request.pool_release, operation_id: order.operation_id,
            receipt_id: receipt.iter().map(|byte| format!("{byte:02x}")).collect() })
    }

    pub(crate) async fn inspect_predecessor(
        &self, name: &str, org: &str, id: Uuid, source: Uuid, order: HostedPredecessorHandoff,
    ) -> Result<Option<[u8; 32]>> {
        self.authority.inspect_predecessor_receipt(name, id, org, source, order).await
    }

    pub(crate) async fn connect_reaper(
        binding: &JournalFile,
        settings: &NodeConfiguration,
        storage: CellStorage,
    ) -> Result<Self> {
        let kms = application_keys(settings, &storage)?;
        let authority = ActivationAuthority::for_bound_cell_operator(binding).await?;
        let journal = connect_journal(binding)?;
        Ok(Self {
            journal,
            authority,
            kms,
            storage,
            cached: None,
            apple_sync: settings.apple_sync,
            object_io: rtdb_storage::IoLane::cell(),
            prepared_checkpoints: Arc::default(),
            application_grants: false,
            #[cfg(feature = "dst")]
            simulation: None,
        })
    }

    pub(crate) async fn schedule_disposal(
        &self,
        directory: &dyn Directory,
        name: &str,
        org: &str,
        id: Uuid,
    ) -> Result<NativeDisposal> {
        let Some(record) = directory.deployment_by_name(name).await? else {
            return Err(pending(
                "The original application installation is not available",
            ));
        };
        let namespaces = self.retirement_namespaces().await?;
        require_installation(&record, id, org, namespaces)?;
        let epoch = match record.lifecycle {
            Lifecycle::Live | Lifecycle::Quarantined => {
                let requested = request_disposal(directory, name, org, id, namespaces).await?;
                let proposed = requested
                    .epoch
                    .checked_add(1)
                    .and_then(NonZeroU64::new)
                    .ok_or_else(identity)?;
                self.authority
                    .schedule_retirement(name, id, proposed)
                    .await?
            }
            Lifecycle::Deleting | Lifecycle::Deleted => self
                .authority
                .scheduled_retirement(name, id)
                .await?
                .ok_or_else(identity)?,
            _ => return Err(identity()),
        };
        let reserved = reserve_disposal(directory, name, org, id, namespaces, RetirementScope::Installation).await?;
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
            .scheduled_retirement(name, id)
            .await?
            .map(|epoch| disposal_status(record, epoch))
            .transpose()
    }

    pub(crate) async fn settle_predecessor(
        &self, directory: &dyn Directory, name: &str, org: &str, id: Uuid, order: HostedPredecessorHandoff,
    ) -> Result<Option<[u8; 32]>> {
        let record = directory.deployment_by_name(name).await?.ok_or_else(identity)?;
        let namespaces = self.retirement_namespaces().await?;
        require_installation(&record, id, org, namespaces)?;
        let retirement = match self.authority.predecessor_retirement(name, id, org, &self.journal).await? {
            Some(retirement) => retirement,
            None if matches!(record.lifecycle, Lifecycle::Live | Lifecycle::Quarantined | Lifecycle::Vacant) => {
                require_settled_placement(&record)?;
                self.authority.schedule_predecessor_retirement(name, id, org, order, &self.journal).await?;
                self.authority.predecessor_retirement(name, id, org, &self.journal).await?.ok_or_else(identity)?
            }
            None => return Err(identity()),
        };
        if retirement.handoff != order || record.install_attempt != Some(retirement.install_attempt) {
            return Err(identity());
        }
        let reserved = reserve_disposal(directory, name, org, id, namespaces, RetirementScope::Predecessor).await?;
        if reserved.lifecycle != Lifecycle::Deleted { return Ok(None); }
        self.publish_predecessor_settlement(directory, &reserved, id, order).await.map(Some)
    }

    pub(super) async fn resume_disposal(
        &self,
        directory: &dyn Directory,
        record: &DeploymentRecord,
        namespaces: StorageNamespaces,
    ) -> Result<()> {
        let id = Uuid::parse_str(&record.id).map_err(|_| identity())?;
        if !matches!(
            record.lifecycle,
            Lifecycle::Live | Lifecycle::Quarantined | Lifecycle::Deleting | Lifecycle::Vacant | Lifecycle::Deleted
        ) || require_installation(record, id, &record.org, namespaces).is_err()
        {
            return Ok(());
        }
        if let Some(retirement) = self.authority.predecessor_retirement(&record.name, id, &record.org, &self.journal).await? {
            if record.install_attempt != Some(retirement.install_attempt) { return Err(identity()); }
            let reserved = reserve_disposal(
                directory, &record.name, &record.org, id, namespaces, RetirementScope::Predecessor,
            ).await?;
            if reserved.lifecycle == Lifecycle::Deleted {
                return self.publish_predecessor_settlement(directory, &reserved, id, retirement.handoff).await.map(drop);
            }
            if reserved.holder.is_none() {
                self.finish_predecessor(directory, &reserved, id, retirement).await?;
            }
            return Ok(());
        }
        if record.lifecycle == Lifecycle::Vacant { return Err(identity()); }
        let signed = self
            .authority
            .scheduled_retirement(&record.name, id)
            .await?;
        match (record.lifecycle, signed) {
            (Lifecycle::Deleting, Some(epoch)) => {
                if record.holder.is_none() {
                    self.finish_disposal(directory, record, epoch).await?;
                }
                Ok(())
            }
            (Lifecycle::Deleting, None) => Err(identity()),
            (_, Some(_)) => {
                reserve_disposal(directory, &record.name, &record.org, id, namespaces, RetirementScope::Installation).await?;
                Ok(())
            }
            (_, None) => Ok(()),
        }
    }

    async fn finish_predecessor(
        &self, directory: &dyn Directory, record: &DeploymentRecord, deployment: Uuid, retirement: PredecessorRetirement,
    ) -> Result<()> {
        let name = &record.name;
        let org = &record.org;
        let order = retirement.handoff;
        let io = IoRegion::new();
        let media = async {
            let store = self.objects(Some(name), io.clone()).await?;
            let vault = self.kms.recovery_vault_identity().await?;
            let objects = read_storage_namespace(store.as_ref()).await?.ok_or_else(identity)?;
            require_installation(record, deployment, org, namespaces(objects, vault))?;
            let plan = if let Some(plan) = retirement.plan {
                plan
            } else {
                let cut = self.authority.close_predecessor_stream(name, deployment, org, order, &self.journal).await?;
                let scope = self.authority.scope(name)?;
                let database = self.database_for_maintenance(order.predecessor.incarnation, cut.stream, scope, store.clone())?;
                database.check_activation_scope(cut.through).await?;
                let readback = Box::pin(database.inspect_retirement_cut(cut)).await?;
                self.authority.authorize_predecessor_disposal(name, deployment, org, order, readback).await?
            };
            self.settle_application_providers(plan.cut, plan.generation, store.as_ref(), vault).await
        }.await;
        io.close_and_wait().await;
        let disposed = complete_disposal(directory, record, media?.receipt(record), RetirementScope::Predecessor).await?;
        self.publish_predecessor_settlement(directory, &disposed, deployment, order).await.map(drop)
    }

    async fn publish_predecessor_settlement(
        &self, directory: &dyn Directory, record: &DeploymentRecord, deployment: Uuid, order: HostedPredecessorHandoff,
    ) -> Result<[u8; 32]> {
        let digest = predecessor_receipt_digest(record, order)?;
        self.authority.publish_predecessor_receipt(&record.name, deployment, &record.org, order, digest).await?;
        admin::update_installation(directory, &record.id, |current| {
            if predecessor_receipt_digest(current, order)? != digest { return Err(identity()); }
            current.application_retirement_requested = false;
            Ok(())
        }).await?;
        Ok(digest)
    }

    async fn finish_disposal(
        &self,
        directory: &dyn Directory,
        record: &DeploymentRecord,
        scheduled: NonZeroU64,
    ) -> Result<()> {
        let id = Uuid::parse_str(&record.id).map_err(|_| identity())?;
        let io = IoRegion::new();
        let media = async {
            let store = self.objects(Some(&record.name), io.clone()).await?;
            let vault = self.kms.recovery_vault_identity().await?;
            let objects = read_storage_namespace(store.as_ref()).await?.ok_or_else(identity)?;
            require_installation(record, id, &record.org, namespaces(objects, vault))?;
            let (cut, generation) = self
                .disposal_plan(record, id, scheduled, store.clone())
                .await?;
            self.settle_application_providers(cut, generation, store.as_ref(), vault).await
        }
        .await;
        io.close_and_wait().await;
        complete_disposal(directory, record, media?.receipt(record), RetirementScope::Installation).await.map(drop)
    }

    async fn settle_application_providers(
        &self, cut: SignedApplicationCut, generation: u64,
        store: &dyn ObjectStore, vault: Uuid,
    ) -> Result<ProviderDisposal> {
        let stream = cut.stream;
        let observed = match self.journal.head(stream).await {
            Ok(head) => {
                let proof = self.journal.cut(stream, head).await.map_err(journal_error)?;
                let application = ApplicationStream { stream, anchor: self.journal.anchor() };
                let observed = SignedApplicationCut::verify(&proof, application)?;
                Some((head.0, observed == cut))
            },
            Err(JournalError::Deleted) => None,
            Err(error) => return Err(journal_error(error)),
        };
        if !decision::confirms_terminal(cut.through.0, observed) {
            return Err(identity());
        }
        let incarnation = Uuid::from_u128(stream.0);
        let generation = Generation {
            database: incarnation,
            number: generation,
        };
        let generations = self
            .kms
            .provisioned_generations(vault, incarnation)
            .await?;
        if !generations.contains(&generation) {
            return Err(identity());
        }
        self.kms.require_generation_retirement(vault, &generations, 0).await?;
        let serving_inventory = self.purge_application(incarnation, store).await?;
        let serving_prefix_observed_empty_at_ms = now_ms();
        if self.kms.provisioned_generations(vault, incarnation).await? != generations {
            return Err(pending("The application key inventory changed during object disposal"));
        }
        self.kms.require_generation_retirement(vault, &generations, 0).await?;
        for &generation in &generations {
            self.kms.retire(generation, 0).await?;
        }
        for &generation in &generations {
            self.kms.destroy(generation).await?;
            if !self.kms.generation_destroyed(generation).await? {
                return Err(pending("The application key destruction has not been observed"));
            }
        }
        if self
            .kms
            .provisioned_generations(vault, incarnation)
            .await?
            != generations
        {
            return Err(pending(
                "The application key inventory changed during withdrawal",
            ));
        }
        let key_withdrawn_at_ms = now_ms();
        match self.journal.delete(stream).await {
            Ok(()) | Err(JournalError::Deleted) | Err(JournalError::Unavailable) => {}
            Err(error) => return Err(journal_error(error)),
        }
        match self.journal.head(stream).await {
            Err(JournalError::Deleted) => {}
            Ok(_) => {
                return Err(pending(
                    "The permanent application stream deletion has not been observed",
                ));
            }
            Err(error) => return Err(journal_error(error)),
        }
        let journals_retired_at_ms = now_ms().max(key_withdrawn_at_ms);
        Ok(ProviderDisposal {
            journals_retired_at_ms,
            key_withdrawn_at_ms,
            serving_prefix_observed_empty_at_ms,
            serving_inventory,
        })
    }

    async fn disposal_plan(
        &self,
        record: &DeploymentRecord,
        deployment: Uuid,
        scheduled: NonZeroU64,
        store: Arc<dyn ObjectStore>,
    ) -> Result<(SignedApplicationCut, u64)> {
        let evidence = self
            .authority
            .inspect_disposal_source(&record.name, deployment, scheduled, &self.journal)
            .await?;
        if let Some(plan) = evidence.plan {
            let HostedDisposalPlan::Commissioned { stream, terminal, generation } = plan else {
                return Err(uncommissioned());
            };
            let cut = evidence.cut.filter(|cut| evidence.stream == Some(stream) && cut.stream == stream && cut.through == terminal)
                .ok_or_else(identity)?;
            self.authority.seal_bound_retirement(&record.name, deployment, scheduled, &self.journal).await?;
            return Ok((cut, generation));
        }
        let stream = evidence.stream.ok_or_else(uncommissioned)?;
        let head = match self.journal.head(stream).await {
            Ok(Lsn(0)) | Err(JournalError::NotFound) => return Err(uncommissioned()),
            Ok(head) => head,
            Err(error) => return Err(journal_error(error)),
        };
        let custody = self.authority.status(&record.name).await?.destination_cell;
        let scope = rtdb_db::ActivationScope::for_cell(self.authority.identity(), &record.name, custody)?;
        let database = self.database_for_maintenance(Uuid::from_u128(stream.0), stream, scope, store)?;
        database.check_activation_scope(head).await?;
        let cut = self.authority
            .seal_bound_retirement(&record.name, deployment, scheduled, &self.journal)
            .await?;
        let readback = Box::pin(database.inspect_retirement_cut(cut)).await?;
        self.authority
            .authorize_hosted_disposal(&record.name, deployment, scheduled, readback)
            .await?;
        self.authority.seal_bound_retirement(&record.name, deployment, scheduled, &self.journal).await?;
        Ok((readback.cut(), readback.generation().number))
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
            CellStorage::Local { .. } | CellStorage::Replicated { .. } => {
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
                inventory.require_versioned().await?;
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

async fn complete_disposal(
    directory: &dyn Directory, record: &DeploymentRecord, receipt: DisposalReceipt, scope: RetirementScope,
) -> Result<DeploymentRecord> {
    admin::update_installation(directory, &record.id, |current| {
        if current.slot_generation != record.slot_generation
            || current.epoch != record.epoch
            || current.storage_namespaces != record.storage_namespaces
            || current.holder.is_some()
        {
            return Err(identity());
        }
        match current.lifecycle {
            Lifecycle::Deleted if current.disposal.is_some() => Ok(()),
            _ if reserves_disposal(current) && current.disposal.is_none() => {
                current.disposal = Some(Box::new(receipt.clone()));
                current.lifecycle = Lifecycle::Deleted;
                current.application_retirement_requested = scope == RetirementScope::Predecessor;
                Ok(())
            }
            _ => Err(identity()),
        }
    })
    .await
}

fn predecessor_receipt_digest(record: &DeploymentRecord, order: HostedPredecessorHandoff) -> Result<[u8; 32]> {
    let receipt = record.disposal.as_deref().filter(|receipt| {
        record.lifecycle == Lifecycle::Deleted && record.holder.is_none()
            && receipt.deployment == record.id && receipt.incarnation == record.slot_generation && receipt.epoch == record.epoch
    }).ok_or_else(identity)?;
    let evidence = serde_json::to_vec(&(order, &record.name, &record.org, record.storage_namespaces, receipt)).map_err(|_| identity())?;
    let mut sha = ring::digest::Context::new(&ring::digest::SHA256);
    sha.update(b"rtdb.multi/predecessor-settlement/v1\0");
    sha.update(&evidence);
    Ok(sha.finish().as_ref().try_into().expect("SHA-256 has 32 bytes"))
}

async fn request_disposal(
    directory: &dyn Directory,
    name: &str,
    org: &str,
    id: Uuid,
    namespaces: StorageNamespaces,
) -> Result<DeploymentRecord> {
    admin::update_installation(directory, &id.to_string(), |current| {
        require_installation(current, id, org, namespaces)?;
        if current.name != name {
            return Err(identity());
        }
        match current.lifecycle {
            Lifecycle::Deleting | Lifecycle::Deleted if current.application_retirement_requested || current.disposal.is_some() => Ok(()),
            Lifecycle::Live | Lifecycle::Quarantined => {
                require_settled_placement(current)?;
                current.application_retirement_requested = true;
                Ok(())
            }
            _ => Err(identity()),
        }
    }).await
}

async fn reserve_disposal(
    directory: &dyn Directory,
    name: &str,
    org: &str,
    id: Uuid,
    namespaces: StorageNamespaces,
    scope: RetirementScope,
) -> Result<DeploymentRecord> {
    admin::update_installation(directory, &id.to_string(), |current| {
        require_installation(current, id, org, namespaces)?;
        if current.name != name {
            return Err(identity());
        }
        let compute_drained = scope == RetirementScope::Predecessor && current.holder.is_none()
            && current.recovery_enrollment_closed && current.serving_residences.as_ref().is_some_and(Vec::is_empty);
        match current.lifecycle {
            Lifecycle::Deleting if compute_drained => {
                current.lifecycle = Lifecycle::Vacant;
                Ok(())
            }
            Lifecycle::Deleting | Lifecycle::Deleted => Ok(()),
            Lifecycle::Vacant if current.application_retirement_requested => Ok(()),
            Lifecycle::Vacant => {
                current.epoch = current.epoch.checked_add(1).ok_or_else(identity)?;
                current.application_retirement_requested = true;
                Ok(())
            }
            Lifecycle::Live | Lifecycle::Quarantined => {
                require_settled_placement(current)?;
                let parked_epoch = current.epoch.checked_add(1).ok_or_else(identity)?;
                if current.holder.is_none() {
                    current.epoch = parked_epoch;
                }
                current.lifecycle = if compute_drained { Lifecycle::Vacant } else { Lifecycle::Deleting };
                current.application_retirement_requested = true;
                Ok(())
            }
            _ => Err(identity()),
        }
    })
    .await
}

fn reserves_disposal(record: &DeploymentRecord) -> bool {
    record.lifecycle == Lifecycle::Deleting
        || record.lifecycle == Lifecycle::Vacant && record.application_retirement_requested
}

fn disposal_status(record: DeploymentRecord, epoch: NonZeroU64) -> Result<NativeDisposal> {
    match (record.lifecycle, record.disposal) {
        (Lifecycle::Deleted, Some(receipt))
            if record.holder.is_none()
                && receipt.deployment == record.id
                && receipt.incarnation == record.slot_generation
                && receipt.epoch == record.epoch =>
        {
            Ok(NativeDisposal::Disposed { epoch, receipt })
        }
        (Lifecycle::Live | Lifecycle::Quarantined | Lifecycle::Deleting, None) => {
            Ok(NativeDisposal::Scheduled(epoch))
        }
        _ => Err(identity()),
    }
}

fn require_settled_placement(record: &DeploymentRecord) -> Result<()> {
    if record.active_move(now_ms()).is_some() {
        return Err(pending(
            "The application placement is still moving",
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
        && record.slot_generation == 1
        && record.storage_namespaces == Some(namespaces)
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

fn uncommissioned() -> Anomaly {
    pending("Application disposal requires its original commissioned journal")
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
    async fn predecessor_releases_its_slot_after_local_enrollment_drains() {
        let directory = rtdb_directory::MemoryDirectory::new();
        let id = Uuid::new_v4();
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [7; 32] };
        let mut record = admin::installation_record(id, "tenant", "team").unwrap();
        record.install_attempt = Some(NonZeroU64::MIN);
        record.storage_namespaces = Some(namespaces);
        let residence = rtdb_directory::ServingResidence { instance: Uuid::new_v4(), control_address: "127.0.0.1:1234".into() };
        record.serving_residences = Some(vec![residence]);
        let admitted = directory.admit_deployment(record, 1).await.unwrap();
        let mut fenced = admitted.clone();
        fenced.recovery_enrollment_closed = true;
        fenced.epoch += 1;
        directory.replace_deployment(fenced, admitted.version).await.applied().unwrap();

        let reserved = reserve_disposal(directory.as_ref(), "tenant", "team", id, namespaces, RetirementScope::Predecessor).await.unwrap();
        assert_eq!(reserved.lifecycle, Lifecycle::Deleting);
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 1);
        let mut drained = reserved.clone();
        drained.serving_residences = Some(Vec::new());
        directory.replace_deployment(drained, reserved.version).await.applied().unwrap();
        let vacant = reserve_disposal(directory.as_ref(), "tenant", "team", id, namespaces, RetirementScope::Predecessor).await.unwrap();
        assert_eq!(vacant.lifecycle, Lifecycle::Vacant);
        assert_eq!(vacant.epoch, reserved.epoch);
        assert_eq!(directory.deployment_occupancy().await.unwrap(), 0);
        assert_eq!(directory.take_application_retirements(namespaces, now_ms()).await.unwrap(), [vacant]);
    }

    #[tokio::test]
    async fn vacant_predecessor_custody_is_settled_without_charging_a_slot() {
        let directory = rtdb_directory::MemoryDirectory::new();
        let id = Uuid::new_v4();
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [7; 32] };
        let mut record = admin::installation_record(id, "tenant", "team").unwrap();
        record.storage_namespaces = Some(namespaces);
        let mut vacant = directory.admit_deployment(record, 1).await.unwrap();
        vacant.lifecycle = Lifecycle::Vacant;
        let vacant = directory.replace_deployment(vacant.clone(), vacant.version).await.applied().unwrap();

        let reserved = reserve_disposal(directory.as_ref(), "tenant", "team", id, namespaces, RetirementScope::Predecessor).await.unwrap();
        assert_eq!(reserved.lifecycle, Lifecycle::Vacant);
        assert_eq!(reserved.epoch, vacant.epoch + 1);
        assert_eq!(reserve_disposal(directory.as_ref(), "tenant", "team", id, namespaces, RetirementScope::Predecessor).await.unwrap(), reserved);
        let other = admin::installation_record(Uuid::new_v4(), "other", "team").unwrap();
        directory.admit_deployment(other, 1).await.unwrap();
        assert_eq!(directory.take_application_retirements(namespaces, now_ms()).await.unwrap(), [reserved.clone()]);

        let mut wake = reserved.clone();
        wake.lifecycle = Lifecycle::Restoring;
        wake.regional_placement = Some(rtdb_directory::RegionalPlacement { epoch: NonZeroU64::MIN, operation: Uuid::new_v4() });
        assert!(matches!(directory.admit_replacement(wake, reserved.version, 2).await,
            rtdb_directory::ReplaceOutcome::Refused(error) if error.code == "rtdb.directory/vacancy"));
        let receipt = DisposalReceipt {
            deployment: reserved.id.clone(), incarnation: reserved.slot_generation, epoch: reserved.epoch,
            journals_retired_at_ms: 1, key_withdrawn_at_ms: 1, serving_prefix_observed_empty_at_ms: 1,
            serving_inventory: ServingInventory::LocalDirectory,
        };
        let settled = complete_disposal(directory.as_ref(), &reserved, receipt.clone(), RetirementScope::Predecessor).await.unwrap();
        assert_eq!(settled.lifecycle, Lifecycle::Deleted);
        assert_eq!(settled.disposal.as_deref(), Some(&receipt));
        assert!(settled.application_retirement_requested);
        assert_eq!(directory.take_application_retirements(namespaces, now_ms()).await.unwrap(), [settled.clone()]);
        assert_eq!(complete_disposal(directory.as_ref(), &reserved, receipt, RetirementScope::Predecessor).await.unwrap(), settled);
    }

    #[tokio::test]
    async fn native_disposal_keeps_the_owner_until_the_holder_parks_at_the_signed_epoch() {
        let directory = rtdb_directory::MemoryDirectory::new();
        let id = Uuid::new_v4();
        let namespaces = StorageNamespaces {
            objects: Uuid::new_v4(),
            keys: [7; 32],
        };
        let holder = rtdb_directory::MemberId("node".into());
        let mut record = admin::installation_record(id, "tenant", "team").unwrap();
        record.storage_namespaces = Some(namespaces);
        record.epoch = 7;
        record.holder = Some(holder.clone());
        let record = directory.create_deployment(record).await.unwrap();
        assert!(
            reserve_disposal(directory.as_ref(), "tenant", "other", id, namespaces, RetirementScope::Installation)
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
                reserve_disposal(directory.as_ref(), "tenant", "team", id, other, RetirementScope::Installation)
                    .await
                    .is_err()
            );
        }
        assert!(request_disposal(directory.as_ref(), "tenant", "other", id, namespaces).await.is_err());
        assert!(directory.take_application_retirements(namespaces, now_ms()).await.unwrap().is_empty());
        let requested = request_disposal(directory.as_ref(), "tenant", "team", id, namespaces).await.unwrap();
        assert_eq!(requested.lifecycle, Lifecycle::Live);
        assert_eq!(requested.holder, record.holder);
        assert_eq!(requested.epoch, record.epoch);
        assert_eq!(directory.take_application_retirements(namespaces, now_ms()).await.unwrap(), [requested]);

        let reserved = reserve_disposal(directory.as_ref(), "tenant", "team", id, namespaces, RetirementScope::Installation)
            .await
            .unwrap();
        assert_eq!(reserved.lifecycle, Lifecycle::Deleting);
        assert_eq!(reserved.holder.as_ref(), Some(&holder));
        assert_eq!(reserved.epoch, record.epoch);
        assert!(reserved.writer_pool().is_none());
        let epoch = NonZeroU64::new(record.epoch + 1).unwrap();
        assert_eq!(
            reserve_disposal(directory.as_ref(), "tenant", "team", id, namespaces, RetirementScope::Installation)
                .await
                .unwrap(),
            reserved
        );
        assert!(
            matches!(disposal_status(reserved.clone(), epoch).unwrap(), NativeDisposal::Scheduled(observed) if observed == epoch)
        );
        assert!(rtdb_directory::park(&reserved, &holder, epoch.get()).is_none());
        let parked = rtdb_directory::park(&reserved, &holder, record.epoch).unwrap();
        let observed = directory
            .replace_deployment(parked, reserved.version)
            .await
            .into_applied()
            .unwrap()
            .unwrap();
        assert!(observed.holder.is_none());
        assert_eq!(observed.epoch, epoch.get());
        let retry = reserve_disposal(directory.as_ref(), "tenant", "team", id, namespaces, RetirementScope::Installation)
            .await
            .unwrap();
        assert_eq!(retry, observed);
        assert!(
            matches!(disposal_status(retry, epoch).unwrap(), NativeDisposal::Scheduled(observed) if observed == epoch)
        );
    }

    #[tokio::test]
    async fn native_disposal_preserves_the_signed_epoch_when_park_wins_the_directory_race() {
        let directory = rtdb_directory::MemoryDirectory::new();
        let id = Uuid::new_v4();
        let namespaces = StorageNamespaces {
            objects: Uuid::new_v4(),
            keys: [7; 32],
        };
        let holder = rtdb_directory::MemberId("node".into());
        let mut record = admin::installation_record(id, "tenant", "team").unwrap();
        record.storage_namespaces = Some(namespaces);
        record.epoch = 7;
        record.holder = Some(holder.clone());
        let record = directory.create_deployment(record).await.unwrap();
        let epoch = NonZeroU64::new(record.epoch + 1).unwrap();
        assert!(
            matches!(disposal_status(record.clone(), epoch).unwrap(), NativeDisposal::Scheduled(observed) if observed == epoch)
        );
        let parked = rtdb_directory::park(&record, &holder, record.epoch).unwrap();
        let parked = directory
            .replace_deployment(parked, record.version)
            .await
            .into_applied()
            .unwrap()
            .unwrap();
        assert_eq!(parked.lifecycle, Lifecycle::Live);
        let reserved = reserve_disposal(directory.as_ref(), "tenant", "team", id, namespaces, RetirementScope::Installation)
            .await
            .unwrap();
        assert_eq!(reserved.lifecycle, Lifecycle::Deleting);
        assert!(reserved.holder.is_none());
        assert_eq!(reserved.epoch, parked.epoch + 1);
        assert_ne!(reserved.epoch, epoch.get());
        assert!(
            matches!(disposal_status(reserved.clone(), epoch).unwrap(), NativeDisposal::Scheduled(observed) if observed == epoch)
        );
        assert_eq!(
            reserve_disposal(directory.as_ref(), "tenant", "team", id, namespaces, RetirementScope::Installation)
                .await
                .unwrap(),
            reserved
        );

        let receipt = DisposalReceipt {
            deployment: reserved.id.clone(),
            incarnation: reserved.slot_generation,
            epoch: reserved.epoch,
            journals_retired_at_ms: 1,
            key_withdrawn_at_ms: 1,
            serving_prefix_observed_empty_at_ms: 1,
            serving_inventory: ServingInventory::LocalDirectory,
        };
        let mut settled = reserved.clone();
        settled.lifecycle = Lifecycle::Deleted;
        settled.disposal = Some(Box::new(receipt.clone()));
        let settled = directory
            .replace_deployment(settled, reserved.version)
            .await
            .into_applied()
            .unwrap()
            .unwrap();
        let retry = reserve_disposal(directory.as_ref(), "tenant", "team", id, namespaces, RetirementScope::Installation)
            .await
            .unwrap();
        assert_eq!(retry, settled);
        assert!(
            matches!(disposal_status(retry, epoch).unwrap(), NativeDisposal::Disposed { epoch: observed, receipt: record } if observed == epoch && *record == receipt)
        );
    }

    #[tokio::test]
    async fn native_disposal_leaves_an_uncommissioned_name_untouched() {
        let directory = rtdb_directory::MemoryDirectory::new();
        let id = Uuid::new_v4();
        let namespaces = StorageNamespaces {
            objects: Uuid::new_v4(),
            keys: [9; 32],
        };
        assert!(
            reserve_disposal(directory.as_ref(), "tenant", "team", id, namespaces, RetirementScope::Installation)
                .await
                .is_err()
        );
        assert!(
            directory
                .deployment_by_name("tenant")
                .await
                .unwrap()
                .is_none()
        );
    }
}
