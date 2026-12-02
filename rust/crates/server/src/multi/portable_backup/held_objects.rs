#[cfg(unix)]
use crate::multi::activation::operator::attestation::Intent;
use crate::multi::activation::operator::attestation::KeyEvidence;

use super::*;
use super::lineage::HeldLineage;
use rtdb_crypt::RecoveryKeyHold;
use rtdb_db::{BackupObjectReadback, HoldRef, PreparedAttachmentReadback};
use rtdb_storage::ObjectVersionHold;
use rtdb_types::PhysicalObjectVersion;

mod acquire;
pub(super) mod prepared_inputs;
pub(super) use acquire::Acquirer;
pub(super) use acquire::require_staging_open;
pub(super) use acquire::read_published_lineage;
#[cfg(unix)]
pub(super) use acquire::Abandon;

#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Readback {
    pub(super) incarnation: Uuid,
    pub(super) archive_sha256: String,
    journal_head: u64,
    pub(super) checkpoint: String,
    pub(super) held_versions: Vec<PhysicalObjectVersion>,
    pub(super) object_holds_verified: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) key_hold: Option<RecoveryKeyHold>,
    /// The restored checkpoint's custody hold, proved in the destination's history.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) hold: Option<HoldRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) lineage: Option<HeldLineage>,
}

impl Readback {
    fn confirmed(incarnation: Uuid, checked: BackupObjectReadback, key_hold: Option<RecoveryKeyHold>, lineage: Option<HeldLineage>) -> Self {
        Self {
            incarnation,
            archive_sha256: digest_hex(&checked.installation.manifest_sha256()),
            journal_head: checked.journal_head.0,
            checkpoint: checked.checkpoint.to_string(),
            held_versions: checked.versions,
            object_holds_verified: true,
            key_hold,
            hold: checked.hold,
            lineage,
        }
    }

    pub(super) fn digest(&self) -> Result<[u8; 32]> {
        let bytes = serde_json::to_vec(self).map_err(|error| Anomaly::fault("rtdb/backup-object-readback", error.to_string()))?;
        let mut digest = Sha256::new();
        digest.update(b"rtdb.hosted-recovery-readback/v1\0");
        digest.update(bytes);
        Ok(digest.finalize().into())
    }

    fn pinned_versions(&self) -> Vec<PhysicalObjectVersion> {
        self.held_versions.iter().chain(self.lineage.iter().flat_map(HeldLineage::versions)).cloned().collect()
    }
}

struct VerifiedReadback {
    report: Readback,
    #[cfg(unix)]
    installation: rtdb_db::InstalledBackup,
    #[cfg(unix)]
    intent: Intent,
    #[cfg(unix)]
    source: crate::multi::activation::recovery::InstallationSource,
    #[cfg(unix)]
    durability: Option<activation::HostedDurability>,
}

struct StagedBackup {
    archive_sha256: [u8; 32],
    receipt: staged::StageReceipt,
}

impl StagedBackup {
    async fn staging_order(&self, store: &dyn ObjectStore) -> Result<staged::StagingOrder> {
        let hold = self.receipt.key_hold;
        let order = staged::read_staging_order(store, hold.authority, hold.generation.database).await?
            .ok_or_else(invalid_readback)?;
        if order.key_hold != hold || order.intent != self.receipt.intent || order.source != self.receipt.source {
            return Err(invalid_readback());
        }
        Ok(order)
    }

    async fn held_lineage(
        &self, incarnation: Uuid, order: &staged::StagingOrder, store: &dyn ObjectStore, holds: Option<&dyn ObjectVersionHold>,
    ) -> Result<HeldLineage> {
        let object = order.lineage;
        let (version, bytes) = object.read(incarnation, self.archive_sha256, store, holds).await?;
        if let Some(prefix) = &order.prefix {
            let (metadata, _) = rtdb_db::PreparedRecoveryBackup::read_lineage(&bytes)?;
            if metadata != prefix.metadata()? { return Err(invalid_readback()); }
            prefix.require_version(incarnation, store, holds).await?;
        }
        Ok(HeldLineage { object, manifest: self.archive_sha256, version, prefix: order.prefix.clone() })
    }
}

#[derive(Clone, Copy)]
enum ReadSource {
    SavedVersions,
    #[cfg(unix)]
    ServingNames,
}

pub(super) fn read_receipt<T: serde::de::DeserializeOwned>(path: &Path, max_bytes: u64) -> Result<T> {
    let file = File::open(path).map_err(io_error)?;
    if !file.metadata().map_err(io_error)?.is_file() {
        return Err(invalid_readback());
    }
    let mut bytes = Vec::new();
    file.take(max_bytes + 1).read_to_end(&mut bytes).map_err(io_error)?;
    if bytes.len() as u64 > max_bytes {
        return Err(invalid_readback());
    }
    serde_json::from_slice(&bytes).map_err(|_| invalid_readback())
}

pub(super) async fn read_provider_record<T: serde::de::DeserializeOwned>(
    store: &dyn ObjectStore, key: &rtdb_storage::ObjectKey, limit: usize,
) -> Result<Option<T>> {
    let size = match store.head_fresh(key).await {
        Ok(metadata) => usize::try_from(metadata.size).ok().filter(|size| *size <= limit).ok_or_else(invalid_readback)?,
        Err(rtdb_storage::Error::MissingObject(_)) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let bytes = store.get_fresh_exact(key, size).await?;
    serde_json::from_slice(&bytes).map(Some).map_err(|_| invalid_readback())
}

#[derive(Clone, Debug)]
enum Evidence<T> {
    File(PathBuf),
    Value(T),
}

impl<T: Clone + serde::de::DeserializeOwned> Evidence<T> {
    fn read(&self, limit: u64) -> Result<T> {
        match self {
            Self::File(path) => read_receipt(path, limit),
            Self::Value(value) => Ok(value.clone()),
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct Verifier {
    archive: Option<PathBuf>,
    readback: Option<Evidence<Readback>>,
    stage_receipt: Evidence<staged::StageReceipt>,
    incarnation: Uuid,
    authority: Uuid,
    scope: ActivationScope,
    destination: HostedDatabase,
}

impl Verifier {
    pub(super) fn parse(mut fields: BTreeMap<String, String>) -> Result<Self> {
        let archive = fields.remove("--archive").map(PathBuf::from);
        let incarnation = backup_uuid(&backup_field(&mut fields, "--incarnation")?)?;
        let authority = backup_uuid(&backup_field(&mut fields, "--authority-id")?)?;
        let destination = HostedDatabase::parse(&mut fields)?;
        let readback = fields.remove("--readback").map(|path| Evidence::File(path.into()));
        let stage_receipt = Evidence::File(backup_field(&mut fields, "--stage-receipt")?.into());
        let cell = backup_uuid(&backup_field(&mut fields, "--cell-id")?)?;
        let scope = ActivationScope::for_cell(authority, &destination.name, Some(cell))?;
        if !fields.is_empty() {
            return Err(arguments_error());
        }
        Ok(Self { archive, readback, stage_receipt, incarnation, authority, scope, destination })
    }

    #[cfg(unix)]
    pub(super) fn from_stage(destination: HostedDatabase, receipt: staged::StageReceipt) -> Result<Self> {
        Ok(Self {
            archive: None,
            readback: None,
            incarnation: receipt.intent.candidate()?,
            authority: receipt.intent.authority_id,
            scope: receipt.intent.scope()?,
            stage_receipt: Evidence::Value(receipt),
            destination,
        })
    }

    pub(super) async fn run(self) -> Result<Value> {
        serde_json::to_value(self.verify(ReadSource::SavedVersions, None).await?.report)
            .map_err(|error| Anomaly::fault("rtdb/backup-object-readback", error.to_string()))
    }

    fn staged_backup(&self) -> Result<StagedBackup> {
        let receipt = self.stage_receipt.read(4096)?;
        let archive_sha256 = match &self.archive {
            Some(path) => Sha256::digest(read_archive(path)?).into(),
            None => {
                let encoded = &receipt.manifest_sha256;
                if encoded.len() != 64 || !encoded.is_ascii() { return Err(invalid_readback()); }
                let mut digest = [0; 32];
                for (at, byte) in digest.iter_mut().enumerate() {
                    *byte = u8::from_str_radix(&encoded[at * 2..at * 2 + 2], 16).map_err(|_| invalid_readback())?;
                }
                digest
            }
        };
        if receipt.intent.authority_id != self.authority || receipt.intent.scope()? != self.scope
            || receipt.intent.candidate()? != self.incarnation || receipt.manifest_sha256 != digest_hex(&archive_sha256)
        {
            return Err(invalid_readback());
        }
        Ok(StagedBackup { archive_sha256, receipt })
    }

    async fn verify(self, source: ReadSource, authority: Option<&activation::ActivationAuthority>) -> Result<VerifiedReadback> {
        let staged = self.staged_backup()?;
        let requested = self.readback.as_ref().map(|readback| readback.read(32 << 20)).transpose()?;
        if requested.as_ref().is_some_and(|readback| {
            readback.incarnation != self.incarnation || readback.archive_sha256 != digest_hex(&staged.archive_sha256)
                || !readback.object_holds_verified || readback.held_versions.is_empty()
                || readback.key_hold != Some(staged.receipt.key_hold)
        }) {
            return Err(invalid_readback());
        }
        let root = rtdb_storage::ObjectKey::new("multi")?;
        let remotes = BTreeMap::new();
        let io = IoRegion::new();
        let inventory = self.destination.objects.versioned_inventory(&root, &remotes).await?.with_io_region(Arc::clone(&io));
        inventory.require_versioned().await?;
        if &staged.receipt.object_namespace != inventory.namespace() {
            return Err(invalid_readback());
        }
        let result = async {
            let provider = self.destination.objects.open(&root, &remotes, Arc::clone(&io)).await?;
            let order = staged.staging_order(provider.as_ref()).await?;
            let durability: Option<activation::HostedDurability> = match source {
                #[cfg(unix)]
                ReadSource::ServingNames => {
                    if order.destination_journal_sha256 != activation::destination::DestinationJournal::bound_digest(&self.destination.journal)? {
                        return Err(invalid_readback());
                    }
                    let objects = activation::read_storage_namespace(provider.as_ref()).await?.ok_or_else(invalid_readback)?;
                    let keys = FileKms::open(&self.destination.key_vault, || SystemClock.now().0)?;
                    keys.require_recovery_vault(order.vault_identity).await?;
                    Some(activation::HostedDurability::new(
                        &self.destination.journal.anchor, objects, activation::HostedDurability::vault_namespace(order.vault_identity),
                    )?)
                }
                ReadSource::SavedVersions => None,
            };
            let store = match (&requested, source) {
                (Some(readback), ReadSource::SavedVersions) => inventory.pinned_read_store(&readback.pinned_versions())?,
                _ => provider,
            };
            #[cfg(unix)]
            if matches!(source, ReadSource::ServingNames) {
                let readback = requested.as_ref().ok_or_else(invalid_readback)?;
                acquire::require_attestation_plan(store.as_ref(), &staged.receipt, readback).await?;
            }
            let held_lineage = staged.held_lineage(self.incarnation, &order, store.as_ref(), Some(&inventory)).await?;
            let captured = match authority {
                Some(authority) => page_custody_capture(authority, &staged.receipt, &inventory).await?,
                None => None,
            };
            let attachments = match source {
                #[cfg(unix)]
                ReadSource::ServingNames => PreparedAttachmentReadback::ServingNames,
                ReadSource::SavedVersions => PreparedAttachmentReadback::Observe,
            };
            let (checked, key_hold) = self.inspect(&staged, &order, store, Some(&inventory), attachments, captured.as_ref()).await?;
            Ok::<_, Anomaly>((checked, key_hold, held_lineage, durability))
        }.await;
        io.close_and_wait().await;
        let (checked, key_hold, held_lineage, _durability) = result?;
        #[cfg(unix)]
        let installation = checked.installation;
        let current = Readback::confirmed(self.incarnation, checked, Some(key_hold), Some(held_lineage));
        if requested.is_some_and(|previous| previous != current) {
            return Err(invalid_readback());
        }
        Ok(VerifiedReadback {
            report: current,
            #[cfg(unix)]
            installation,
            #[cfg(unix)]
            intent: staged.receipt.intent,
            #[cfg(unix)]
            source: staged.receipt.source,
            #[cfg(unix)]
            durability: _durability,
        })
    }

    async fn inspect(
        &self, staged: &StagedBackup, order: &staged::StagingOrder, store: Arc<dyn ObjectStore>, holds: Option<&dyn ObjectVersionHold>,
        attachments: PreparedAttachmentReadback<'_>, captured: Option<&staged::ReservedPageKeys>,
    ) -> Result<(BackupObjectReadback, RecoveryKeyHold)> {
        let keys = Arc::new(FileKms::open(&self.destination.key_vault, || SystemClock.now().0)?);
        let (mut database, _) = self.destination.open(self.incarnation, self.scope, store.clone(), keys.clone())?;
        let mut checked = match (order.prefix.is_some(), holds) {
            (true, holds) => database.inspect_prepared_backup_custody(Some(staged.archive_sha256), holds, attachments).await?
                .ok_or_else(invalid_readback)?,
            (false, Some(holds)) => database.check_installed_backup_object_holds(staged.archive_sha256, holds).await?,
            (false, None) => database.observe_installed_backup_object_versions(staged.archive_sha256).await?,
        };
        let receipt = &staged.receipt;
        let key = KeyEvidence { generation: checked.generation.number, authority_sha256: receipt.key_hold.authority_sha256 };
        let hold = receipt.intent.installed_key_hold(&checked.installation, key)?;
        if hold != receipt.key_hold || hold.generation != checked.generation {
            return Err(invalid_readback());
        }
        keys.require_recovery_key(hold).await?;
        if receipt.page_history.is_some() != checked.installation.page_custody().is_some() { return Err(invalid_readback()); }
        if let Some(history) = receipt.page_history {
            use rtdb_store::StoredPageKeys;
            let pages = StoredPageKeys::new(store, self.incarnation, history.uuid());
            let verified = pages.verify_installation(
                keys.as_ref(), checked.installation.source_basis().position(), holds, captured.map(|capture| capture.keys.as_slice()),
            )
                .await?.ok_or_else(invalid_readback)?;
            if Some(pages.custody_commitment(&verified.versions)?) != checked.installation.page_custody()
                || checked.installation.page_keys_unreadable_by().is_some_and(|deadline| Some(deadline) != verified.unreadable_by)
            {
                return Err(invalid_readback());
            }
            checked.versions.extend(verified.versions);
        }
        Ok((checked, hold))
    }
}

/// Signs the hosted installation the verifier read back: the staged backup's key, its provider
/// objects, and the restored checkpoint's custody hold. The attester
/// holds only reader credentials and writes nothing to the destination journal. A readback with no
/// hold for this operation has no attestation.
#[cfg(unix)]
#[derive(Clone, Debug)]
pub(super) struct Attester {
    verifier: Verifier,
    signing_key: PathBuf,
}

#[cfg(unix)]
impl Attester {
    pub(super) fn parse(mut fields: BTreeMap<String, String>) -> Result<Self> {
        let signing_key = backup_field(&mut fields, "--attestation-signing-key")?.into();
        let verifier = Verifier::parse(fields)?;
        if verifier.readback.is_none() {
            return Err(arguments_error());
        }
        Ok(Self { verifier, signing_key })
    }

    pub(super) async fn run(self) -> Result<Value> {
        let authority = activation::installed(None).await?
            .ok_or_else(|| Anomaly::incorrect("rtdb/backup-attestation-authority", "Configure the independent activation journal reader"))?;
        self.run_with_authority(&authority).await
    }

    pub(super) fn for_readback(mut verifier: Verifier, readback: Readback, signing_key: PathBuf) -> Self {
        verifier.readback = Some(Evidence::Value(readback));
        Self { verifier, signing_key }
    }

    pub(super) async fn run_with_authority(self, authority: &activation::ActivationAuthority) -> Result<Value> {
        serde_json::to_value(self.attest(authority).await?)
            .map_err(|error| Anomaly::fault("rtdb/backup-attestation", error.to_string()))
    }

    pub(super) async fn attest(self, authority: &activation::ActivationAuthority) -> Result<crate::multi::activation::operator::attestation::Attestation> {
        use crate::multi::activation::operator::attestation::{Attestation, signing_key};

        let checked = self.verifier.verify(ReadSource::ServingNames, Some(authority)).await?;
        let key_hold = checked.report.key_hold.ok_or_else(invalid_readback)?;
        let hold = checked.report.hold.filter(|hold| hold.id == key_hold.operation)
            .ok_or_else(crate::multi::activation::operator::missing_hold)?;
        let durability = checked.durability.ok_or_else(invalid_readback)?;
        let key = signing_key(&self.signing_key)?;
        Attestation::sign_hosted_installation(
            authority, checked.intent, &checked.installation, key_hold, hold, checked.report.digest()?, durability, checked.source, &key,
        ).await
    }
}

async fn page_custody_capture(
    authority: &activation::ActivationAuthority, receipt: &staged::StageReceipt, inventory: &rtdb_s3::VersionedInventory,
) -> Result<Option<staged::ReservedPageKeys>> {
    use activation::recovery::Operation;

    let intent = &receipt.intent;
    let operation = Operation { predecessor: intent.expected, operation_id: intent.operation_id };
    let (expected, reserved) = authority.portable_recovery_custody(&intent.database, operation).await?;
    if expected != receipt.page_history { return Err(invalid_readback()); }
    if let Some(reserved) = reserved {
        let uploads = inventory.staging_uploads(intent.authority_id, intent.candidate()?)?;
        let captured = staged::ReservedPageKeys::read(&uploads, &reserved.archive, reserved.archive_bytes).await?;
        if Some(captured.history) != expected || captured.through != receipt.source_position { return Err(invalid_readback()); }
        return Ok(Some(captured));
    }
    Ok(None)
}
fn invalid_readback() -> Anomaly {
    Anomaly::incorrect("rtdb/backup-object-readback", "The object readback must match the verified staged backup")
}
