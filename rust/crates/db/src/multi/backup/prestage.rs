use std::sync::Arc;

use bytes::Bytes;
use rtdb_crypt::{Context, Generation, Kms};
use rtdb_format::journal::{ObjectId, ObjectKind};
use rtdb_store::{ObjectKey, ObjectStore, read_observed_file};
use rtdb_types::{Anomaly, PhysicalObjectVersion, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{MultiDatabase, PreparedCheckpointCache, RecoveryBackup, files::Attachment, invalid_backup};

pub(super) const MAX_RECEIPT_BYTES: usize = 8192;

pub struct PreparedBackupFiles<'a> {
    pub store: &'a Arc<dyn ObjectStore>,
    pub keys: Arc<dyn Kms>,
    pub generation: Generation,
    pub checkpoints: Option<&'a PreparedCheckpointCache>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct FileReceipt {
    destination: String,
    version: PhysicalObjectVersion,
    ciphertext_bytes: usize,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PreparedAttachments {
    entries: Vec<PreparedAttachment>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PreparedAttachment {
    source: String,
    destination: String,
    version: PhysicalObjectVersion,
}

impl PreparedAttachments {
    pub fn versions(&self) -> impl Iterator<Item = &PhysicalObjectVersion> {
        self.entries.iter().map(|entry| &entry.version)
    }

    pub(super) fn require_sources(&self, files: &[String]) -> Result<()> {
        if !self.entries.iter().map(|entry| &entry.source).eq(files) { return Err(invalid_backup()); }
        Ok(())
    }

    pub(super) fn relocations(&self, generation: Generation) -> Result<super::RelocationIndex> {
        let mut index = super::RelocationIndex::default();
        for entry in &self.entries {
            let source_file = entry.source.parse()?;
            let destination_file: ObjectId = entry.destination.parse()?;
            if destination_file.database != generation.database || destination_file.kind != ObjectKind::File
                || index.prepared_versions.insert(destination_file, super::files::version_digest(&entry.version)).is_some()
            {
                return Err(invalid_backup());
            }
            index.relocations.push(super::BackupFileRelocation { source_file, destination_file });
        }
        Ok(index)
    }
}

impl PreparedBackupFiles<'_> {
    async fn read_receipt(&self, source: ObjectId) -> Result<Option<(Bytes, ObjectId, PhysicalObjectVersion)>> {
        let key = receipt_key(self.generation, source)?;
        let size = match self.store.head_fresh(&key).await {
            Ok(meta) => usize::try_from(meta.size).ok().filter(|size| *size <= MAX_RECEIPT_BYTES).ok_or_else(invalid_backup)?,
            Err(rtdb_storage::Error::MissingObject(_)) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let sealed = self.store.get_fresh_exact(&key, size).await?;
        let (destination, version) = self.destination(source, &sealed).await?;
        Ok(Some((sealed, destination, version)))
    }

    pub(super) async fn lookup(&self, source: ObjectId) -> Result<Option<Bytes>> {
        Ok(self.read_receipt(source).await?.map(|(receipt, _, _)| receipt))
    }

    pub(super) async fn verify_attachments(&self, sources: &[String]) -> Result<PreparedAttachments> {
        let mut entries = Vec::with_capacity(sources.len());
        for source in sources {
            let (_, destination, version) = self.read_receipt(source.parse()?).await?.ok_or_else(invalid_backup)?;
            entries.push(PreparedAttachment { source: source.clone(), destination: destination.to_string(), version });
        }
        Ok(PreparedAttachments { entries })
    }

    pub(super) async fn destination(&self, source: ObjectId, sealed: &[u8]) -> Result<(ObjectId, PhysicalObjectVersion)> {
        let opened = rtdb_crypt::open(self.keys.as_ref(), self.generation.database, receipt_context(source), sealed).await?;
        let receipt: FileReceipt = serde_json::from_slice(&opened.bytes).map_err(|_| invalid_backup())?;
        let destination: ObjectId = receipt.destination.parse().map_err(|_| invalid_backup())?;
        if opened.generation != self.generation || destination.database != self.generation.database
            || destination.kind != ObjectKind::File || receipt.ciphertext_bytes > super::PortableBackup::MAX_BYTES
        {
            return Err(invalid_backup());
        }
        let observed = self.store.observe_head(&ObjectKey::new(destination.to_string())?).await?;
        if observed.version.as_ref() != Some(&receipt.version) || observed.value.size != receipt.ciphertext_bytes as u64 {
            return Err(invalid_backup());
        }
        Ok((destination, receipt.version))
    }
}

impl MultiDatabase {
    pub async fn prepare_backup_files(&mut self, recovery: &RecoveryBackup) -> Result<usize> {
        let backup = &recovery.backup;
        let generation = Generation { database: self.options.database, number: self.state().generation };
        let mut count = 0;
        for (source, attachment) in backup.files.iter().flat_map(|files| files.entries()) {
            let Attachment::Inline(bytes) = attachment else { return Err(invalid_backup()); };
            let store = self.store.clone();
            let keys = self.stream.kms.clone();
            let prepared = PreparedBackupFiles { store: &store, keys: keys.clone(), generation, checkpoints: None };
            if prepared.lookup(source).await?.is_none() {
                let lease = self.authority()?;
                if self.upper().saturating_add(self.options.lease_micros / 2) >= lease.until {
                    self.renew().await?;
                }
                backup.custody_keys.check_readable(backup.custody_generation).await?;
                let destination = self.write_file(bytes).await?;
                let observed = store.observe_head(&ObjectKey::new(destination.to_string())?).await?;
                let version = observed.version.ok_or_else(prestage_unavailable)?;
                let ciphertext_bytes = usize::try_from(observed.value.size).ok()
                    .filter(|length| *length <= bytes.len().saturating_add(4096)).ok_or_else(invalid_backup)?;
                let opened = read_observed_file(store.as_ref(), keys.as_ref(), destination, ciphertext_bytes, Some(&version)).await?;
                if opened.generation != generation || opened.bytes.as_slice() != bytes { return Err(invalid_backup()); }

                let receipt = FileReceipt { destination: destination.to_string(), version, ciphertext_bytes };
                let record = serde_json::to_vec(&receipt).map_err(|_| invalid_backup())?;
                let sealed = rtdb_crypt::seal(keys.as_ref(), generation, receipt_context(source), &record).await?;
                if sealed.len() > MAX_RECEIPT_BYTES { return Err(invalid_backup()); }
                let written = store.put(&receipt_key(generation, source)?, sealed.into()).await;
                if prepared.lookup(source).await?.is_none() {
                    written?;
                    return Err(invalid_backup());
                }
            }
            count += 1;
        }
        Ok(count)
    }
}

fn source_fingerprint(source: ObjectId) -> sha2::digest::Output<Sha256> {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.recovery.prepared-file/v1\0");
    digest.update(source.to_string().as_bytes());
    digest.finalize()
}

fn receipt_context(source: ObjectId) -> Context {
    Context::CustodyValue { binding: source_fingerprint(source).into() }
}

fn receipt_key(generation: Generation, source: ObjectId) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("db/{}/recovery-prestage/{:x}", generation.database, source_fingerprint(source)))?)
}

fn prestage_unavailable() -> Anomaly {
    Anomaly::unsupported("rtdb/backup-prestage-versions", "Pre-staging requires exact provider object versions")
}
