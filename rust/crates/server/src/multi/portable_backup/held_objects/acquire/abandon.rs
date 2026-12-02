use crate::multi::activation::{
    HostedDurability, read_storage_namespace,
    destination::DestinationJournal,
    operator::{AbandonedCandidate, HostedPublisher, authorize_abandoned},
};

use super::*;
use super::super::prepared_inputs;

#[derive(Clone, Debug)]
pub(in crate::multi::portable_backup) struct Abandon {
    selection: Selection,
    authority_socket: Option<PathBuf>,
    objects: rtdb_s3::S3Config,
    journal: crate::config::JournalFile,
    key_vault: PathBuf,
}

#[derive(Clone, Debug)]
enum Selection {
    StageReceipt(PathBuf),
    ProviderRecord { authority: Uuid, candidate: Uuid },
    Operation(attestation::Intent),
}

enum StagingSettlement {
    Acquired(HoldPlan),
    Retired,
}

enum AbandonAuthority<'a> {
    Broker(&'a Path),
    Reaper(&'a ActivationAuthority, &'a HostedPublisher),
}

impl AbandonAuthority<'_> {
    async fn authorize(&self, intent: attestation::Intent, hold: Option<RecoveryKeyHold>, inventory: &VersionedInventory)
        -> Result<AbandonedCandidate> {
        match self {
            Self::Broker(socket) => authorize_abandoned(socket, intent, hold, inventory.namespace().clone()).await,
            Self::Reaper(authority, publisher) => publisher.abandoned_candidate(authority, &intent, hold, inventory.namespace()).await,
        }
    }
}

impl Abandon {
    pub(in crate::multi::portable_backup) fn parse(mut fields: BTreeMap<String, String>) -> Result<Self> {
        let selection = match fields.remove("--stage-receipt") {
            Some(path) => Selection::StageReceipt(path.into()),
            None => {
                let authority = backup_uuid(&backup_field(&mut fields, "--authority-id")?)?;
                let candidate = backup_uuid(&backup_field(&mut fields, "--incarnation")?)?;
                if let Some(operation) = fields.remove("--operation-id") {
                    let incarnation = backup_uuid(&backup_field(&mut fields, "--expected-incarnation")?)?;
                    let revision = backup_field(&mut fields, "--expected-revision")?.parse::<u64>()
                        .ok().filter(|revision| *revision != 0).ok_or_else(arguments_error)?;
                    Selection::Operation(attestation::Intent {
                        authority_id: authority,
                        database: backup_field(&mut fields, "--database")?,
                        expected: crate::multi::activation::Binding { incarnation, revision },
                        operation_id: backup_uuid(&operation)?,
                        cell: Some(backup_uuid(&backup_field(&mut fields, "--cell-id")?)?),
                        incarnation: candidate,
                    })
                } else {
                    Selection::ProviderRecord { authority, candidate }
                }
            }
        };
        let authority_socket = PathBuf::from(backup_field(&mut fields, "--authority-socket")?);
        let binding = backup_field(&mut fields, "--journal")?;
        let journal = crate::config::JournalFile::read(Path::new(&binding))?;
        let key_vault = backup_field(&mut fields, "--key-vault")?.into();
        let objects = hosted_s3(&mut fields)?;
        if !authority_socket.is_absolute() || !fields.is_empty() {
            return Err(arguments_error());
        }
        Ok(Self { selection, authority_socket: Some(authority_socket), objects, journal, key_vault })
    }

    pub(in crate::multi::portable_backup) async fn run(self) -> Result<Value> {
        let socket = self.authority_socket.as_deref().ok_or_else(arguments_error)?;
        self.settle(AbandonAuthority::Broker(socket)).await
    }

    pub(in crate::multi::portable_backup) async fn retire_planned(
        authority: &ActivationAuthority, publisher: &HostedPublisher, intent: attestation::Intent,
        journal: &crate::config::JournalFile, objects: &rtdb_s3::S3Config, key_vault: &Path,
    ) -> Result<()> {
        Self { selection: Selection::Operation(intent), authority_socket: None, objects: objects.clone(), journal: journal.clone(),
            key_vault: key_vault.into() }.settle(AbandonAuthority::Reaper(authority, publisher)).await.map(drop)
    }

    async fn settle(&self, authorization: AbandonAuthority<'_>) -> Result<Value> {
        let (authority, candidate, receipt, operation) = match &self.selection {
            Selection::StageReceipt(path) => {
                let receipt: staged::StageReceipt = read_receipt(path, 4096)?;
                (receipt.intent.authority_id, receipt.intent.candidate()?, Some(receipt), None)
            }
            Selection::ProviderRecord { authority, candidate } => (*authority, *candidate, None, None),
            Selection::Operation(intent) => (intent.authority_id, intent.candidate()?, None, Some(intent)),
        };
        let root = ObjectKey::new("multi")?;
        let remotes = BTreeMap::new();
        let inventory = self.objects.versioned_inventory(&root, &remotes).await?;
        inventory.require_versioned().await?;
        if receipt.as_ref().is_some_and(|receipt| &receipt.object_namespace != inventory.namespace()) {
            return Err(invalid_plan());
        }
        let destination = DestinationJournal::connect_bound(&self.journal).await?;
        let keys = FileKms::open(&self.key_vault, || SystemClock.now().0)?;
        let io = IoRegion::new();
        let result = async {
            let store = self.objects.open(&root, &remotes, Arc::clone(&io)).await?;
            let key = acquisition_key(authority, candidate)?;
            if let Some(intent) = operation {
                let abandoned = authorization.authorize(intent.clone(), None, &inventory).await?;
                if abandoned.journal_sha256 != destination.connection_sha256 { return Err(invalid_plan()); }
                let vault = self.require_target(store.as_ref(), &keys, abandoned.target.durability).await?;
                let uploads = inventory.staging_uploads(authority, candidate)?;
                uploads.close().await?;
                let uninstalled = uninstalled_hold(&intent, abandoned.control_sha256)?;
                if select_uninstalled_closure(store.as_ref(), &key, uninstalled).await? {
                    destination.delete_candidate(&abandoned.target.stream).await?;
                    let hold = prepared_inputs::retire_abandoned(store.as_ref(), &inventory, uninstalled, false).await?;
                    keys.abandon_recovery_key(vault, hold).await?;
                    keys.abandon_recovery_key(vault, staged::page_key_abandonment(hold)).await?;
                    uploads.purge_abandoned().await?;
                    return Ok(json!({
                        "incarnation": candidate, "operation_id": intent.operation_id,
                        "retired_versions": 0, "journal_retired": true, "generation_destroyed": true, "objects_purged": true,
                    }));
                }
            }
            let plan = match read_acquisition(store.as_ref(), &key).await? {
                Some(Acquisition::Planned(plan)) => plan,
                _ => {
                    let order = staged::read_staging_order(store.as_ref(), authority, candidate).await?
                        .ok_or_else(invalid_plan)?;
                    if order.intent.authority_id != authority || order.intent.candidate()? != candidate
                        || receipt.as_ref().is_some_and(|receipt| receipt.intent != order.intent || receipt.key_hold != order.key_hold)
                    {
                        return Err(invalid_plan());
                    }
                    let operation = order.key_hold.operation;
                    let closed = self.close_staging(store.as_ref(), &key, &inventory, &destination, &keys, order, &authorization).await?;
                    match closed {
                        StagingSettlement::Acquired(plan) => plan,
                        StagingSettlement::Retired => return Ok(json!({
                            "incarnation": candidate, "operation_id": operation, "retired_versions": 0,
                            "journal_retired": true, "generation_destroyed": true, "objects_purged": true,
                        })),
                    }
                }
            };
            let hold = plan.key_hold;
            let intent = match receipt {
                Some(receipt) if receipt.key_hold == hold && plan.intent == receipt.intent =>
                    receipt.intent,
                Some(_) => return Err(invalid_plan()),
                None => plan.intent.clone(),
            };
            if hold.generation.database != candidate || hold.authority != authority || intent.authority_id != authority
                || intent.candidate()? != candidate || intent.operation_id != hold.operation || intent.cell.is_none()
            {
                return Err(invalid_plan());
            }
            if let Some(order) = staged::read_staging_order(store.as_ref(), authority, candidate).await? {
                if order.intent != intent || order.key_hold != hold || order.destination_journal_sha256 != destination.connection_sha256 {
                    return Err(invalid_plan());
                }
                keys.require_recovery_vault(order.vault_identity).await?;
            }
            keys.require_recovery_key_custody(hold).await?;
            let targets = plan.targets(&inventory)?;
            let retired_versions = targets.len();
            let abandoned = authorization.authorize(intent, Some(hold), &inventory).await?;
            if abandoned.journal_sha256 != destination.connection_sha256 { return Err(invalid_plan()); }
            let vault = self.require_target(store.as_ref(), &keys, abandoned.target.durability).await?;
            destination.delete_candidate(&abandoned.target.stream).await?;
            let uploads = inventory.staging_uploads(hold.authority, candidate)?;
            uploads.require_closed().await?;
            prepared_inputs::retire_abandoned(store.as_ref(), &inventory, hold, true).await?;
            for (key, version) in targets {
                prepared_inputs::retire_held_version(&inventory, &key, version, hold.operation).await?;
            }
            keys.abandon_recovery_key(vault, hold).await?;
            keys.abandon_recovery_key(vault, staged::page_key_abandonment(hold)).await?;
            uploads.retire_source_archive().await?;
            Ok(json!({
                "incarnation": candidate, "operation_id": hold.operation,
                "retired_versions": retired_versions, "journal_retired": true, "generation_destroyed": true,
            }))
        }.await;
        io.close_and_wait().await;
        result
    }

    async fn close_staging(
        &self, store: &dyn ObjectStore, key: &ObjectKey, inventory: &VersionedInventory,
        destination: &DestinationJournal, keys: &FileKms, order: staged::StagingOrder, authorization: &AbandonAuthority<'_>,
    ) -> Result<StagingSettlement> {
        let hold = order.key_hold;
        let abandoned = authorization.authorize(order.intent.clone(), Some(hold), inventory).await?;
        if abandoned.journal_sha256 != order.destination_journal_sha256 || abandoned.journal_sha256 != destination.connection_sha256 {
            return Err(invalid_plan());
        }
        if self.require_target(store, keys, abandoned.target.durability).await? != order.vault_identity {
            return Err(invalid_plan());
        }
        let uploads = inventory.staging_uploads(hold.authority, hold.generation.database)?;
        staged::save_staging_order(store, &uploads, &order).await?;
        let closed = ClosedAcquisition { abandoned_before_acquisition: hold };
        let bytes = serde_json::to_vec(&closed).map_err(|_| invalid_plan())?;
        let written = store.put(key, Bytes::from(bytes)).await;
        match read_acquisition(store, key).await? {
            Some(Acquisition::Planned(plan)) => return Ok(StagingSettlement::Acquired(plan)),
            Some(Acquisition::Closed(observed)) if observed.abandoned_before_acquisition == hold => (),
            _ => {
                written?;
                return Err(invalid_plan());
            }
        }
        uploads.close().await?;
        destination.delete_candidate(&abandoned.target.stream).await?;
        prepared_inputs::retire_abandoned(store, inventory, hold, true).await?;
        keys.abandon_recovery_key(order.vault_identity, hold).await?;
        keys.abandon_recovery_key(order.vault_identity, staged::page_key_abandonment(hold)).await?;
        uploads.purge_abandoned().await?;
        Ok(StagingSettlement::Retired)
    }

    async fn require_target(&self, store: &dyn ObjectStore, keys: &FileKms, selected: HostedDurability) -> Result<Uuid> {
        let vault = keys.recovery_vault_identity().await?;
        let objects = read_storage_namespace(store).await?.ok_or_else(invalid_plan)?;
        let media = HostedDurability::new(&self.journal.anchor, objects, HostedDurability::vault_namespace(vault))?;
        if media != selected { return Err(invalid_plan()); }
        Ok(vault)
    }
}

fn uninstalled_hold(intent: &attestation::Intent, authority_sha256: [u8; 32]) -> Result<RecoveryKeyHold> {
    use sha2::{Digest, Sha256};

    let mut digest = Sha256::new();
    digest.update(b"rtdb.recovery.uninstalled-key/v1\0");
    digest.update(serde_json::to_vec(intent).map_err(|_| invalid_plan())?);
    Ok(RecoveryKeyHold {
        authority: intent.authority_id, authority_sha256, operation: intent.operation_id,
        generation: rtdb_crypt::Generation { database: intent.candidate()?, number: 1 },
        installation_sha256: digest.finalize().into(),
    })
}

async fn select_uninstalled_closure(store: &dyn ObjectStore, key: &ObjectKey, hold: RecoveryKeyHold) -> Result<bool> {
    let read = read_acquisition(store, key).await?;
    if let Some(acquisition) = read {
        return Ok(matches!(acquisition, Acquisition::Closed(closed) if closed.abandoned_before_acquisition == hold));
    }
    if staged::read_staging_order(store, hold.authority, hold.generation.database).await?.is_some() {
        return Ok(false);
    }
    let closed = ClosedAcquisition { abandoned_before_acquisition: hold };
    let bytes = serde_json::to_vec(&closed).map_err(|_| invalid_plan())?;
    let written = store.put(key, bytes.into()).await;
    match read_acquisition(store, key).await? {
        Some(acquisition) => Ok(matches!(acquisition, Acquisition::Closed(closed) if closed.abandoned_before_acquisition == hold)),
        None => { written?; Err(invalid_plan()) }
    }
}
