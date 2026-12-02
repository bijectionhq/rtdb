use bytes::Bytes;
use rtdb_format::journal::{ObjectId, ObjectKind};
use rtdb_s3::{StagingUploads, VersionedInventory};
use rtdb_storage::{ObjectKey, ObjectVersionHold, remote::decode_provider_key};

use super::{HeldLineage, read_provider_record, *};

const MAX_PLAN_BYTES: usize = 32 << 20;

#[derive(Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::multi::portable_backup) struct PreparedInputPlan {
    pub key_hold: RecoveryKeyHold,
    pub source_archive: PhysicalObjectVersion,
    pub replay_base: PhysicalObjectVersion,
    pub image: PhysicalObjectVersion,
    pub files: Vec<PhysicalObjectVersion>,
    pub lineage: HeldLineage,
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum Selection {
    Prepared(PreparedInputPlan),
    Abandoned,
}

impl PreparedInputPlan {
    pub(in crate::multi::portable_backup) async fn read(
        store: &dyn ObjectStore, authority: Uuid, candidate: Uuid,
    ) -> Result<Option<Self>> {
        match read_selection(store, &plan_key(authority, candidate)?).await? {
            Some(Selection::Prepared(plan)) if plan.key_hold.authority == authority
                && plan.key_hold.generation.database == candidate => Ok(Some(plan)),
            None => Ok(None),
            _ => Err(invalid()),
        }
    }

    pub(in crate::multi::portable_backup) async fn save(self, store: &dyn ObjectStore) -> Result<Self> {
        let hold = self.key_hold;
        let candidate = hold.generation.database;
        if let Some(selected) = Self::read(store, hold.authority, candidate).await? {
            return if self == selected { Ok(selected) } else { Err(invalid()) };
        }
        let key = plan_key(hold.authority, candidate)?;
        let plan = Selection::Prepared(self);
        let bytes = encode(&plan)?;
        let written = store.put(&key, bytes).await;
        match (plan, Self::read(store, hold.authority, candidate).await?) {
            (Selection::Prepared(expected), Some(selected)) if expected == selected => Ok(selected),
            (_, Some(_)) => Err(invalid()),
            (_, None) => { written?; Err(invalid()) }
        }
    }

    pub(in crate::multi::portable_backup) fn targets<'a>(
        &'a self, inventory: &VersionedInventory, uploads: &StagingUploads, include_attachments: bool,
    ) -> Result<Vec<(ObjectKey, &'a PhysicalObjectVersion)>> {
        let candidate = self.key_hold.generation.database;
        let mut targets = self.temporary_targets(uploads)?.into_iter().map(|(key, version)| (key.clone(), version)).collect::<Vec<_>>();
        targets.push((file_key(candidate, &self.image)?, &self.image));
        if include_attachments {
            let mut seen = BTreeSet::from([&self.image.key]);
            for version in &self.files {
                if !seen.insert(&version.key) { return Err(invalid()); }
                targets.push((file_key(candidate, version)?, version));
            }
        }
        let prefix = self.lineage.prefix.as_ref().ok_or_else(invalid)?;
        targets.push((prefix.key(candidate)?, &prefix.version));
        targets.push((self.lineage.object.key(candidate, self.lineage.manifest)?, &self.lineage.version));
        for (key, version) in &targets {
            inventory.check_legal_hold_target(key, version)?;
        }
        Ok(targets)
    }

    pub(super) fn files(&self) -> impl Iterator<Item = &PhysicalObjectVersion> {
        std::iter::once(&self.image).chain(&self.files)
    }

    pub(super) fn attachments_by_id(&self) -> Result<BTreeMap<ObjectId, PhysicalObjectVersion>> {
        let candidate = self.key_hold.generation.database;
        self.files.iter().map(|version| {
            let id = file_key(candidate, version)?.as_str().parse()?;
            Ok((id, version.clone()))
        }).collect()
    }

    fn temporary_targets<'a, 'b>(&'a self, uploads: &'b StagingUploads) -> Result<[(&'b ObjectKey, &'a PhysicalObjectVersion); 2]> {
        Ok([(uploads.selected_archive_key(&self.source_archive)?, &self.source_archive),
            (uploads.replay_base_key(), &self.replay_base)])
    }
}

#[cfg(unix)]
pub(in crate::multi::portable_backup) async fn retire_abandoned(
    store: &dyn ObjectStore, inventory: &VersionedInventory, evidence: RecoveryKeyHold,
    is_exact_hold: bool,
) -> Result<RecoveryKeyHold> {
    let candidate = evidence.generation.database;
    let key = plan_key(evidence.authority, candidate)?;
    let mut selected = read_selection(store, &key).await?;
    if selected.is_none() {
        let written = store.put(&key, encode(&Selection::Abandoned)?).await;
        selected = read_selection(store, &key).await?;
        if selected.is_none() { written?; return Err(invalid()); }
    }
    if let Some(Selection::Prepared(plan)) = selected {
        let hold = plan.key_hold;
        if hold.authority != evidence.authority || hold.authority_sha256 != evidence.authority_sha256
            || hold.operation != evidence.operation || hold.generation != evidence.generation
            || is_exact_hold && hold != evidence
        {
            return Err(invalid());
        }
        let uploads = inventory.staging_uploads(hold.authority, candidate)?;
        uploads.require_closed().await?;
        for (key, version) in plan.targets(inventory, &uploads, true)? {
            retire_held_version(inventory, &key, version, hold.operation).await?;
        }
        retire_unselected_attachments(store, inventory, &uploads, candidate, hold.operation, &[]).await?;
        return Ok(hold);
    }
    let uploads = inventory.staging_uploads(evidence.authority, candidate)?;
    retire_unselected_attachments(store, inventory, &uploads, candidate, evidence.operation, &[]).await?;
    Ok(evidence)
}

pub(in crate::multi::portable_backup) async fn hold_attachments(
    writes: &dyn ObjectStore, reads: &dyn ObjectStore, inventory: &VersionedInventory, uploads: &StagingUploads, candidate: Uuid,
    versions: Vec<PhysicalObjectVersion>,
) -> Result<()> {
    if versions.is_empty() { return Ok(()); }
    let mut keys = BTreeSet::new();
    for version in &versions {
        let key = file_key(candidate, version)?;
        inventory.check_legal_hold_target(&key, version)?;
        if !keys.insert(key) { return Err(invalid()); }
    }
    let bytes = serde_json::to_vec(&versions).map_err(|_| invalid())?;
    if bytes.len() > MAX_PLAN_BYTES { return Err(invalid()); }
    let record = attachment_plan(candidate, &bytes)?;
    let written = writes.put(&record, Bytes::copy_from_slice(&bytes)).await;
    if reads.get_fresh_exact(&record, bytes.len()).await?.as_ref() != bytes {
        written?;
        return Err(invalid());
    }
    for version in &versions {
        let key = file_key(candidate, version)?;
        if inventory.require_held(&key, version).await.is_ok() { continue; }
        if uploads.is_closed().await? { return Err(invalid()); }
        inventory.acquire_legal_hold(&key, version).await?;
    }
    Ok(())
}

#[cfg(unix)]
pub(in crate::multi::portable_backup) async fn retire_unselected_attachments(
    store: &dyn ObjectStore, inventory: &VersionedInventory, uploads: &StagingUploads, candidate: Uuid,
    operation: Uuid, selected: &[PhysicalObjectVersion],
) -> Result<()> {
    uploads.require_closed().await?;
    let prefix = attachment_plans(candidate)?;
    let selected = selected.iter().map(|version| (&version.key, &version.version)).collect::<BTreeSet<_>>();
    let mut retired = BTreeSet::new();
    for entry in store.list(Some(&prefix)).await? {
        let size = usize::try_from(entry.size).ok().filter(|size| *size <= MAX_PLAN_BYTES).ok_or_else(invalid)?;
        let bytes = store.get_fresh_exact(&entry.key, size).await?;
        if entry.key != attachment_plan(candidate, &bytes)? { return Err(invalid()); }
        let versions: Vec<PhysicalObjectVersion> = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        for version in versions {
            let key = file_key(candidate, &version)?;
            inventory.check_legal_hold_target(&key, &version)?;
            if !selected.contains(&(&version.key, &version.version)) && retired.insert((version.key.clone(), version.version.clone())) {
                retire_held_version(inventory, &key, &version, operation).await?;
            }
        }
    }
    inventory.purge(&prefix).await
}

fn file_key(candidate: Uuid, version: &PhysicalObjectVersion) -> Result<ObjectKey> {
    let relative = version.key.strip_prefix("multi/").ok_or_else(invalid)?;
    let key = decode_provider_key(relative)?;
    let id: ObjectId = key.as_str().parse()?;
    if id.database != candidate || id.kind != ObjectKind::File { return Err(invalid()); }
    Ok(key)
}

fn attachment_plans(candidate: Uuid) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("db/{candidate}/recovery-holds"))?)
}

fn attachment_plan(candidate: Uuid, bytes: &[u8]) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("{}/{:x}", attachment_plans(candidate)?, Sha256::digest(bytes)))?)
}

#[cfg(unix)]
pub(in crate::multi::portable_backup) async fn retire_held_version(
    inventory: &VersionedInventory, key: &ObjectKey, version: &PhysicalObjectVersion, operation: Uuid,
) -> Result<()> {
    if inventory.exact_retirement_absent(key, version).await? { return Ok(()); }
    inventory.release_legal_hold(key, version).await?;
    if inventory.exact_retirement_available(key, version).await? {
        inventory.retire_observed_version(key, version).await
    } else {
        let target = inventory.versioned_retirement_target(key, version).await?.ok_or_else(invalid)?;
        inventory.retire_version_behind_tombstone(key, version, &target, operation).await
    }
}

#[cfg(unix)]
pub(in crate::multi::portable_backup) async fn release_temporary(
    store: &dyn ObjectStore, inventory: &VersionedInventory, hold: RecoveryKeyHold, manifest: [u8; 32],
) -> Result<()> {
    let candidate = hold.generation.database;
    let key = plan_key(hold.authority, candidate)?;
    if let Some(Selection::Prepared(plan)) = read_selection(store, &key).await? {
        if plan.key_hold != hold || plan.lineage.manifest != manifest { return Err(invalid()); }
        let uploads = inventory.staging_uploads(hold.authority, candidate)?;
        for (key, version) in plan.temporary_targets(&uploads)? {
            inventory.release_legal_hold(key, version).await?;
        }
    }
    Ok(())
}

fn plan_key(authority: Uuid, candidate: Uuid) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("recovery-custody/{authority}/{candidate}/prepared-inputs"))?)
}

async fn read_selection(store: &dyn ObjectStore, key: &ObjectKey) -> Result<Option<Selection>> {
    read_provider_record(store, key, MAX_PLAN_BYTES).await
}

fn encode(selection: &Selection) -> Result<Bytes> {
    let bytes = serde_json::to_vec(selection).map_err(|_| invalid())?;
    if bytes.len() > MAX_PLAN_BYTES { return Err(invalid()); }
    Ok(Bytes::from(bytes))
}

fn invalid() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/backup-prepared-inputs",
        "Prepared custody requires the exact selected versions in the destination allocation")
}
