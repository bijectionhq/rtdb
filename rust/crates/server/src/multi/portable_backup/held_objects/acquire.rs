use bytes::Bytes;
use rtdb_s3::VersionedInventory;
use rtdb_storage::{ObjectKey, remote::decode_provider_key};

use super::{prepared_inputs::PreparedInputPlan, *};
use super::super::staged::phase;
use crate::multi::activation::{ActivationAuthority, operator::attestation};
use rtdb_db::HoldRef;

#[cfg(unix)]
mod abandon;
#[cfg(unix)]
pub(in super::super) use abandon::Abandon;

const MAX_PLAN_BYTES: usize = 32 << 20;

#[derive(Clone, Debug)]
pub(in super::super) struct Acquirer(Verifier);

#[derive(Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct HoldPlan {
    key_hold: RecoveryKeyHold,
    intent: attestation::Intent,
    journal_head: u64,
    /// The custody hold carried by the restored checkpoint.
    hold: HoldRef,
    checkpoint: String,
    versions: Vec<PhysicalObjectVersion>,
    lineage: HeldLineage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    page_history: Option<rtdb_lineage::HistoryId>,
}

#[derive(serde::Deserialize)]
#[serde(untagged)]
enum Acquisition {
    Planned(HoldPlan),
    Closed(ClosedAcquisition),
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct ClosedAcquisition {
    abandoned_before_acquisition: RecoveryKeyHold,
}

impl Acquirer {
    pub(in super::super) fn parse(fields: BTreeMap<String, String>) -> Result<Self> {
        let verifier = Verifier::parse(fields)?;
        if verifier.readback.is_some() {
            return Err(arguments_error());
        }
        Ok(Self(verifier))
    }

    pub(in super::super) async fn run(self) -> Result<Value> {
        let authority = activation::installed(None).await?
            .ok_or_else(|| Anomaly::incorrect("rtdb/backup-object-acquisition-authority", "Configure the independent activation journal reader"))?;
        self.run_with_authority(&authority).await
    }

    pub(in super::super) async fn run_with_authority(self, authority: &ActivationAuthority) -> Result<Value> {
        serde_json::to_value(self.acquire_readback(authority).await?)
            .map_err(|error| Anomaly::fault("rtdb/backup-object-readback", error.to_string()))
    }

    pub(in super::super) fn from_stage(verifier: Verifier) -> Self {
        Self(verifier)
    }

    pub(in super::super) async fn acquire_readback(self, authority: &ActivationAuthority) -> Result<Readback> {
        self.acquire_in(authority, IoRegion::new()).await
    }

    pub(in super::super) async fn acquire_in(self, authority: &ActivationAuthority, io: Arc<IoRegion>) -> Result<Readback> {
        let staged = self.0.staged_backup()?;
        let root = ObjectKey::new("multi")?;
        let remotes = BTreeMap::new();
        let objects = &self.0.destination.objects;
        let operation = staged.receipt.key_hold.operation;
        let result = async {
            let inventory = phase(operation, "open_destination_inventory", async {
                let inventory = objects.versioned_inventory(&root, &remotes).await?.with_io_region(Arc::clone(&io));
                inventory.require_versioned().await?;
                Ok(inventory)
            }).await?;
            let store = objects.open(&root, &remotes, Arc::clone(&io)).await?;
            phase(operation, "acquire_object_holds", self.acquire(authority, &staged, store, &inventory)).await
        }.await;
        io.close_and_wait().await;
        result
    }

    async fn acquire(
        &self, authority: &ActivationAuthority, staged: &StagedBackup,
        store: Arc<dyn ObjectStore>, inventory: &VersionedInventory,
    ) -> Result<Readback> {
        let receipt = &staged.receipt;
        if &receipt.object_namespace != inventory.namespace() {
            return Err(invalid_plan());
        }
        let key_hold = receipt.key_hold;
        let order = staged.staging_order(store.as_ref()).await?;
        inventory.staging_uploads(key_hold.authority, key_hold.generation.database)?.require_closed().await?;
        let plan_key = acquisition_key(key_hold.authority, key_hold.generation.database)?;
        let saved = match read_acquisition(store.as_ref(), &plan_key).await? {
            Some(Acquisition::Planned(plan)) => Some(plan),
            Some(Acquisition::Closed(_)) => return Err(invalid_plan()),
            None => None,
        };
        if saved.as_ref().is_some_and(|plan| plan.key_hold != key_hold || plan.page_history != receipt.page_history) {
            return Err(invalid_plan());
        }
        let selected = if let Some(plan) = &saved {
            inventory.pinned_read_store(&plan.pinned_versions())?
        } else {
            Arc::clone(&store)
        };
        let operation = key_hold.operation;
        let captured = super::page_custody_capture(authority, receipt, inventory).await?;
        let (observed_lineage, observed, observed_key) = phase(operation, "inspect_destination_for_holds", async {
            let lineage = staged.held_lineage(self.0.incarnation, &order, selected.as_ref(), None).await?;
            let (observed, key) = self.0.inspect(staged, &order, selected, None, PreparedAttachmentReadback::Observe, captured.as_ref()).await?;
            Ok((lineage, observed, key))
        }).await?;
        if observed_key != key_hold {
            return Err(invalid_plan());
        }
        let hold = observed.hold.filter(|hold| hold.id == key_hold.operation).ok_or_else(invalid_plan)?;
        let plan = HoldPlan {
            key_hold,
            intent: receipt.intent.clone(),
            journal_head: observed.journal_head.0,
            hold,
            checkpoint: observed.checkpoint.to_string(),
            versions: observed.versions,
            lineage: observed_lineage,
            page_history: receipt.page_history,
        };
        let targets = plan.targets(inventory)?;
        let prepared = if order.prefix.is_some() {
            let prepared = PreparedInputPlan::read(store.as_ref(), key_hold.authority, key_hold.generation.database)
                .await?.ok_or_else(invalid_plan)?;
            if prepared.key_hold != plan.key_hold || prepared.lineage != plan.lineage { return Err(invalid_plan()); }
            let versions = plan.versions.iter().map(|version| (version.key.as_str(), version)).collect::<BTreeMap<_, _>>();
            if prepared.files().any(|version| versions.get(version.key.as_str()) != Some(&version)) {
                return Err(invalid_plan());
            }
            Some(prepared)
        } else {
            None
        };
        phase(operation, "retain_object_hold_plan", async {
            receipt.require_pending(authority, &observed.installation).await?;
            if let Some(saved) = saved {
                if saved != plan {
                    return Err(invalid_plan());
                }
            } else {
                let bytes = serde_json::to_vec(&plan).map_err(|_| invalid_plan())?;
                if bytes.len() > MAX_PLAN_BYTES {
                    return Err(invalid_plan());
                }
                store.put(&plan_key, Bytes::from(bytes)).await?;
                if !matches!(read_acquisition(store.as_ref(), &plan_key).await?,
                    Some(Acquisition::Planned(observed)) if observed == plan)
                {
                    return Err(invalid_plan());
                }
                receipt.require_pending(authority, &observed.installation).await?;
            }
            Ok(())
        }).await?;
        phase(operation, "apply_object_holds", async {
            let already_held = prepared.as_ref().into_iter()
                .flat_map(|plan| plan.files().chain(plan.lineage.versions()))
                .map(|version| version.key.as_str()).collect::<BTreeSet<_>>();
            for (key, version) in targets {
                if already_held.contains(version.key.as_str()) { continue; }
                receipt.require_pending(authority, &observed.installation).await?;
                inventory.acquire_legal_hold(&key, version).await?;
            }
            Ok(())
        }).await?;
        phase(operation, "verify_object_holds", async {
            let pinned = inventory.pinned_read_store(&plan.pinned_versions())?;
            let checked_lineage = staged.held_lineage(self.0.incarnation, &order, pinned.as_ref(), Some(inventory)).await?;
            let observed_attachments = prepared.as_ref().map(PreparedInputPlan::attachments_by_id).transpose()?;
            let readback = observed_attachments.as_ref().map_or(PreparedAttachmentReadback::Observe, PreparedAttachmentReadback::Confirm);
            let (checked, checked_key) = self.0.inspect(staged, &order, pinned, Some(inventory), readback, captured.as_ref()).await?;
            if checked_key != plan.key_hold || checked.journal_head.0 != plan.journal_head
                || checked.hold != Some(plan.hold)
                || checked.checkpoint.to_string() != plan.checkpoint || checked.versions != plan.versions
                || checked_lineage != plan.lineage
            {
                return Err(invalid_plan());
            }
            receipt.require_pending(authority, &checked.installation).await?;
            Ok(Readback::confirmed(self.0.incarnation, checked, Some(checked_key), Some(checked_lineage)))
        }).await
    }
}

impl HoldPlan {
    fn pinned_versions(&self) -> Vec<PhysicalObjectVersion> {
        self.versions.iter().chain(self.lineage.versions()).cloned().collect()
    }

    fn targets(&self, inventory: &VersionedInventory) -> Result<Vec<(ObjectKey, &PhysicalObjectVersion)>> {
        use rtdb_format::journal::{ObjectId, ObjectKind};

        let generation = self.key_hold.generation;
        let checkpoint: ObjectId = self.checkpoint.parse()?;
        if checkpoint.database != generation.database || checkpoint.kind != ObjectKind::Manifest {
            return Err(invalid_plan());
        }
        let token = format!("~rtdb-v1/{}/keys/{:016x}", generation.database.simple(), generation.number);
        let mut seen = BTreeSet::new();
        let mut targets = self.versions.iter().map(|version| {
            let relative = version.key.strip_prefix("multi/").ok_or_else(invalid_plan)?;
            let key = decode_provider_key(relative)?;
            if key.as_str() != token && key.as_str() != self.checkpoint
                && !self.page_history.is_some_and(|history| rtdb_store::StoredPageKeys::owns_path(generation.database, history.uuid(), &key))
            {
                let file: ObjectId = key.as_str().parse()?;
                if file.database != generation.database || file.kind != ObjectKind::File {
                    return Err(invalid_plan());
                }
            }
            if !seen.insert(key.clone()) {
                return Err(invalid_plan());
            }
            inventory.check_legal_hold_target(&key, version)?;
            Ok((key, version))
        }).collect::<Result<Vec<_>>>()?;
        if !seen.contains(&ObjectKey::new(token)?) || !seen.contains(&ObjectKey::new(self.checkpoint.as_str())?) {
            return Err(invalid_plan());
        }
        let key = self.lineage.object.key(generation.database, self.lineage.manifest)?;
        inventory.check_legal_hold_target(&key, &self.lineage.version)?;
        targets.push((key, &self.lineage.version));
        if let Some(prefix) = &self.lineage.prefix {
            let key = prefix.key(generation.database)?;
            inventory.check_legal_hold_target(&key, &prefix.version)?;
            targets.push((key, &prefix.version));
        }
        Ok(targets)
    }
}

fn acquisition_key(authority: Uuid, candidate: Uuid) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("recovery-custody/{authority}/{candidate}/acquisition"))?)
}

async fn read_acquisition(store: &dyn ObjectStore, key: &ObjectKey) -> Result<Option<Acquisition>> {
    read_provider_record(store, key, MAX_PLAN_BYTES).await
}

pub(in crate::multi::portable_backup) async fn read_published_lineage(
    store: &dyn ObjectStore, intent: &attestation::Intent, manifest: [u8; 32], key_hold: RecoveryKeyHold, objects_sha256: [u8; 32],
) -> Result<HeldLineage> {
    let candidate = intent.candidate()?;
    let key = acquisition_key(intent.authority_id, candidate)?;
    let Some(Acquisition::Planned(plan)) = read_acquisition(store, &key).await? else { return Err(lineage::unavailable()); };
    let lineage = plan.lineage;
    if &plan.intent != intent || plan.key_hold != key_hold || lineage.manifest != manifest {
        return Err(lineage::invalid());
    }
    let readback = Readback {
        incarnation: candidate, archive_sha256: digest_hex(&manifest), journal_head: plan.journal_head,
        checkpoint: plan.checkpoint, held_versions: plan.versions, object_holds_verified: true,
        key_hold: Some(key_hold), hold: Some(plan.hold), lineage: Some(lineage.clone()),
    };
    if readback.digest()? != objects_sha256 { return Err(lineage::invalid()); }
    Ok(lineage)
}

pub(in crate::multi::portable_backup) async fn require_staging_open(
    store: &dyn ObjectStore, hold: RecoveryKeyHold,
) -> Result<()> {
    let key = acquisition_key(hold.authority, hold.generation.database)?;
    if matches!(read_acquisition(store, &key).await?, Some(Acquisition::Closed(_))) {
        return Err(invalid_plan());
    }
    Ok(())
}

#[cfg(unix)]
pub(super) async fn require_attestation_plan(
    store: &dyn ObjectStore, receipt: &staged::StageReceipt, readback: &Readback,
) -> Result<()> {
    let hold = receipt.key_hold;
    let key = acquisition_key(hold.authority, hold.generation.database)?;
    match read_acquisition(store, &key).await? {
        Some(Acquisition::Planned(plan)) if plan.key_hold == hold
            && plan.intent == receipt.intent
            && plan.checkpoint == readback.checkpoint
            && plan.versions == readback.held_versions
            && Some(&plan.lineage) == readback.lineage.as_ref()
            && Some(plan.hold) == readback.hold
            && plan.journal_head == readback.journal_head => Ok(()),
        _ => Err(invalid_plan()),
    }
}

fn invalid_plan() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/backup-object-acquisition",
        "The acquisition must use the exact staged object inventory and recovery key hold")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::multi::portable_backup::lineage::LineageObject;
    use rtdb_crypt::Generation;
    use rtdb_storage::MemoryStore;

    #[tokio::test]
    async fn published_lineage_reopens_only_the_attested_provider_version() {
        let intent = attestation::Intent {
            authority_id: Uuid::new_v4(), database: "xtdb".into(),
            expected: crate::multi::activation::Binding { incarnation: Uuid::new_v4(), revision: 1 },
            operation_id: Uuid::new_v4(), cell: Some(Uuid::new_v4()), incarnation: Uuid::new_v4(),
        };
        let candidate = intent.candidate().unwrap();
        let key_hold = RecoveryKeyHold {
            authority: intent.authority_id, authority_sha256: [1; 32], operation: intent.operation_id,
            generation: Generation { database: candidate, number: 1 }, installation_sha256: [2; 32],
        };
        let manifest = [3; 32];
        let object = LineageObject::describe(b"detached proof");
        let held = HeldLineage {
            object, manifest, prefix: None,
            version: PhysicalObjectVersion {
                namespace: rtdb_types::S3ObjectNamespace { bucket: "custody".into(), endpoint: None, region: None },
                key: format!("multi/{}", object.key(candidate, manifest).unwrap()), version: "exact-version".into(),
            },
        };
        let sample_hold = HoldRef {
            id: intent.operation_id,
            checkpoint: rtdb_db::CheckpointRef { at: rtdb_stream_journal::Lsn(3), through: rtdb_stream_journal::Lsn(2), record_sha256: [5; 32] },
        };
        let mut plan = HoldPlan {
            key_hold, intent: intent.clone(), journal_head: 10, hold: sample_hold,
            checkpoint: "checkpoint".into(), versions: vec![], lineage: held.clone(), page_history: None,
        };
        let readback = Readback {
            incarnation: candidate, archive_sha256: digest_hex(&manifest), journal_head: plan.journal_head,
            checkpoint: plan.checkpoint.clone(), held_versions: plan.versions.clone(), object_holds_verified: true,
            key_hold: Some(key_hold), hold: Some(sample_hold), lineage: Some(held.clone()),
        };
        let digest = readback.digest().unwrap();
        let store = MemoryStore::default();
        let key = acquisition_key(intent.authority_id, candidate).unwrap();
        store.put(&key, Bytes::from(serde_json::to_vec(&plan).unwrap())).await.unwrap();
        assert_eq!(read_published_lineage(&store, &intent, manifest, key_hold, digest).await.unwrap(), held);
        assert!(read_published_lineage(&store, &intent, [4; 32], key_hold, digest).await.is_err());
        plan.lineage.version.version = "replacement".into();
        let replacement = MemoryStore::default();
        replacement.put(&key, Bytes::from(serde_json::to_vec(&plan).unwrap())).await.unwrap();
        assert!(read_published_lineage(&replacement, &intent, manifest, key_hold, digest).await.is_err());
    }
}
