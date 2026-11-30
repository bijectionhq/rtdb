#[cfg(unix)]
use crate::multi::activation::operator::attestation::Intent;
use crate::multi::activation::operator::attestation::KeyEvidence;

use super::*;
use super::lineage::{HeldLineage, LineageObject};
use rtdb_crypt::RecoveryKeyHold;
use rtdb_db::{BackupObjectReadback, HoldRef};
use rtdb_storage::ObjectVersionHold;
use rtdb_types::PhysicalObjectVersion;

mod acquire;
pub(super) use acquire::Acquirer;
pub(super) use acquire::require_staging_open;
pub(super) use acquire::read_published_lineage;
#[cfg(unix)]
pub(super) use acquire::Abandon;

#[derive(Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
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
    /// The custody hold the installer wrote beside the restored checkpoint, proved included.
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
        self.held_versions.iter().chain(self.lineage.iter().map(|proof| &proof.version)).cloned().collect()
    }
}

struct VerifiedReadback {
    report: Readback,
    #[cfg(unix)]
    installation: rtdb_db::InstalledBackup,
    #[cfg(unix)]
    intent: Option<Intent>,
}

struct StagedBackup {
    archive_sha256: [u8; 32],
    receipt: Option<staged::StageReceipt>,
}

impl StagedBackup {
    async fn staging_order(&self, store: &dyn ObjectStore) -> Result<Option<staged::StagingOrder>> {
        let Some(receipt) = &self.receipt else { return Ok(None); };
        let hold = receipt.key_hold;
        let order = staged::read_staging_order(store, hold.authority, hold.generation.database).await?;
        if order.as_ref().is_some_and(|order| order.key_hold != hold || order.intent != receipt.intent) {
            return Err(invalid_readback());
        }
        Ok(order)
    }

    async fn held_lineage(
        &self, incarnation: Uuid, lineage: Option<LineageObject>, store: &dyn ObjectStore, holds: Option<&dyn ObjectVersionHold>,
    ) -> Result<Option<HeldLineage>> {
        let Some(lineage) = lineage else { return Ok(None); };
        let (proof, _) = lineage.read(incarnation, self.archive_sha256, store, holds).await?;
        Ok(Some(proof))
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
pub(super) struct Verifier {
    archive: Option<PathBuf>,
    readback: Option<PathBuf>,
    stage_receipt: Option<PathBuf>,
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
        let readback = fields.remove("--readback").map(PathBuf::from);
        let stage_receipt = fields.remove("--stage-receipt").map(PathBuf::from);
        let cell = fields.remove("--cell-id").as_deref().map(backup_uuid).transpose()?;
        let scope = ActivationScope::for_cell(authority, &destination.name, cell)?;
        if !fields.is_empty() || (archive.is_none() && stage_receipt.is_none()) {
            return Err(arguments_error());
        }
        Ok(Self { archive, readback, stage_receipt, incarnation, authority, scope, destination })
    }

    pub(super) async fn run(self) -> Result<Value> {
        serde_json::to_value(self.verify(ReadSource::SavedVersions).await?.report)
            .map_err(|error| Anomaly::fault("rtdb/backup-object-readback", error.to_string()))
    }

    fn staged_backup(&self) -> Result<StagedBackup> {
        let receipt = self.stage_receipt.as_deref()
            .map(|path| read_receipt::<staged::StageReceipt>(path, 4096)).transpose()?;
        let archive_sha256 = match &self.archive {
            Some(path) => Sha256::digest(read_archive(path)?).into(),
            None => {
                let encoded = &receipt.as_ref().ok_or_else(invalid_readback)?.manifest_sha256;
                if encoded.len() != 64 || !encoded.is_ascii() { return Err(invalid_readback()); }
                let mut digest = [0; 32];
                for (at, byte) in digest.iter_mut().enumerate() {
                    *byte = u8::from_str_radix(&encoded[at * 2..at * 2 + 2], 16).map_err(|_| invalid_readback())?;
                }
                digest
            }
        };
        if let Some(receipt) = &receipt {
            if receipt.intent.authority_id != self.authority || receipt.intent.scope()? != self.scope
                || receipt.intent.candidate()? != self.incarnation || receipt.manifest_sha256 != digest_hex(&archive_sha256)
            {
                return Err(invalid_readback());
            }
        }
        Ok(StagedBackup { archive_sha256, receipt })
    }

    async fn verify(self, source: ReadSource) -> Result<VerifiedReadback> {
        let staged = self.staged_backup()?;
        let requested = self.readback.as_deref().map(|path| read_receipt::<Readback>(path, 32 << 20)).transpose()?;
        if requested.as_ref().is_some_and(|readback| {
            readback.incarnation != self.incarnation || readback.archive_sha256 != digest_hex(&staged.archive_sha256)
                || !readback.object_holds_verified || readback.held_versions.is_empty()
                || readback.key_hold != staged.receipt.as_ref().map(|receipt| receipt.key_hold)
        }) {
            return Err(invalid_readback());
        }
        let root = rtdb_storage::ObjectKey::new("multi")?;
        let remotes = BTreeMap::new();
        let inventory = self.destination.objects.versioned_inventory(&root, &remotes).await?;
        inventory.require_versioned().await?;
        let io = IoRegion::new();
        let result = async {
            let provider = self.destination.objects.open(&root, &remotes, Arc::clone(&io)).await?;
            let lineage = staged.staging_order(provider.as_ref()).await?.and_then(|order| order.lineage);
            let store = match (&requested, source) {
                (Some(readback), ReadSource::SavedVersions) => inventory.pinned_read_store(&readback.pinned_versions())?,
                _ => provider,
            };
            #[cfg(unix)]
            if matches!(source, ReadSource::ServingNames)
                && let (Some(receipt), Some(readback)) = (&staged.receipt, &requested)
            {
                acquire::require_attestation_plan(store.as_ref(), receipt, readback).await?;
            }
            let held_lineage = staged.held_lineage(self.incarnation, lineage, store.as_ref(), Some(&inventory)).await?;
            let (checked, key_hold) = self.inspect(&staged, store, Some(&inventory)).await?;
            Ok::<_, Anomaly>((checked, key_hold, held_lineage))
        }.await;
        io.close_and_wait().await;
        let (checked, key_hold, held_lineage) = result?;
        #[cfg(unix)]
        let installation = checked.installation;
        let current = Readback::confirmed(self.incarnation, checked, key_hold, held_lineage);
        if requested.is_some_and(|previous| previous != current) {
            return Err(invalid_readback());
        }
        Ok(VerifiedReadback {
            report: current,
            #[cfg(unix)]
            installation,
            #[cfg(unix)]
            intent: staged.receipt.map(|receipt| receipt.intent),
        })
    }

    async fn inspect(
        &self, staged: &StagedBackup, store: Arc<dyn ObjectStore>, holds: Option<&dyn ObjectVersionHold>,
    ) -> Result<(BackupObjectReadback, Option<RecoveryKeyHold>)> {
        let keys = Arc::new(FileKms::open(&self.destination.key_vault, || SystemClock.now().0)?);
        let (mut database, _) = self.destination.open(self.incarnation, self.scope, store, keys.clone(), false).await?;
        let checked = match holds {
            Some(holds) => database.check_installed_backup_object_holds(staged.archive_sha256, holds).await?,
            None => database.observe_installed_backup_object_versions(staged.archive_sha256).await?,
        };
        let key_hold = if let Some(receipt) = &staged.receipt {
            let key = KeyEvidence { generation: checked.generation.number, authority_sha256: receipt.key_hold.authority_sha256 };
            let hold = receipt.intent.installed_key_hold(&checked.installation, key)?;
            if hold != receipt.key_hold || hold.generation != checked.generation {
                return Err(invalid_readback());
            }
            keys.require_recovery_key(hold).await?;
            Some(hold)
        } else { None };
        Ok((checked, key_hold))
    }
}

/// Signs the hosted installation the verifier read back: the staged backup's key, its provider
/// objects, and the custody hold the installer wrote beside the restored checkpoint. The attester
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
        if verifier.readback.is_none() || verifier.stage_receipt.is_none() {
            return Err(arguments_error());
        }
        Ok(Self { verifier, signing_key })
    }

    pub(super) async fn run(self) -> Result<Value> {
        let authority = activation::installed(None).await?
            .ok_or_else(|| Anomaly::incorrect("rtdb/backup-attestation-authority", "Configure the independent activation journal reader"))?;
        self.run_with_authority(&authority).await
    }

    pub(super) async fn run_with_authority(self, authority: &activation::ActivationAuthority) -> Result<Value> {
        use crate::multi::activation::operator::attestation::{Attestation, signing_key};

        let checked = self.verifier.verify(ReadSource::ServingNames).await?;
        let (intent, key_hold) = checked.intent.zip(checked.report.key_hold).ok_or_else(invalid_readback)?;
        let hold = checked.report.hold.filter(|hold| hold.id == key_hold.operation)
            .ok_or_else(crate::multi::activation::operator::missing_hold)?;
        let key = signing_key(&self.signing_key)?;
        let proof = Attestation::sign_hosted_installation(
            authority, intent, &checked.installation, key_hold, hold, checked.report.digest()?, &key,
        ).await?;
        serde_json::to_value(proof)
            .map_err(|error| Anomaly::fault("rtdb/backup-attestation", error.to_string()))
    }
}

fn invalid_readback() -> Anomaly {
    Anomaly::incorrect("rtdb/backup-object-readback", "The object readback must match the verified staged backup")
}
