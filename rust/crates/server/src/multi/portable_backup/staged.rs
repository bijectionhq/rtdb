use bytes::Bytes;
use legacy_journal::Lsn;
use rtdb_crypt::RecoveryKeyHold;
use rtdb_lineage::SignedApplicationCut;
use rtdb_types::S3ObjectNamespace;

use crate::multi::activation::{
    ActivationAuthority, Binding,
    operator::attestation::{Intent, KeyEvidence},
    recovery::{LossPolicy, Operation, Status},
};

use super::*;
use super::lineage::LineageObject;

#[derive(Clone, Debug)]
pub(super) struct Stage {
    archive: Option<PathBuf>,
    source_key_vault: PathBuf,
    source: Option<BoundSource>,
    operation: Operation,
    destination: HostedDatabase,
}

#[derive(Clone, Debug)]
struct BoundSource {
    journal: crate::config::JournalFile,
    cell: Uuid,
    objects: rtdb_s3::S3Config,
}

struct Candidate {
    incarnation: Uuid,
    cell: Uuid,
    scope: ActivationScope,
    intent: Intent,
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StageReceipt {
    source_incarnation: Uuid,
    source_lsn: u64,
    source_position: u64,
    destination_incarnation: Uuid,
    destination_cell: Uuid,
    destination_position: u64,
    pub(super) manifest_sha256: String,
    pub(super) intent: Intent,
    pub(super) key_hold: RecoveryKeyHold,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) object_namespace: Option<S3ObjectNamespace>,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StagingOrder {
    pub(super) intent: Intent,
    pub(super) key_hold: RecoveryKeyHold,
    pub(super) destination_journal_sha256: [u8; 32],
    pub(super) vault_identity: Uuid,
    #[serde(default, skip_serializing_if = "untracked_uploads")]
    pub(super) tracked_uploads: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) lineage: Option<LineageObject>,
}

fn untracked_uploads(tracked: &bool) -> bool { !*tracked }

fn staging_key(authority: Uuid, candidate: Uuid) -> Result<rtdb_storage::ObjectKey> {
    Ok(rtdb_storage::ObjectKey::new(format!("recovery-custody/{authority}/{candidate}/staging"))?)
}

pub(super) async fn read_staging_order(
    store: &dyn ObjectStore, authority: Uuid, candidate: Uuid,
) -> Result<Option<StagingOrder>> {
    super::held_objects::read_provider_record(store, &staging_key(authority, candidate)?, 4096).await
}

impl StageReceipt {
    pub(super) async fn require_pending(&self, authority: &ActivationAuthority, installed: &rtdb_db::InstalledBackup) -> Result<()> {
        let operation = Operation { predecessor: self.intent.expected, operation_id: self.intent.operation_id };
        let candidate = Candidate::pending(authority, &self.intent.database, operation, installed.source_lsn(), installed.signed_source_cut()).await?;
        if candidate.intent != self.intent || authority.connection_digest()? != self.key_hold.authority_sha256 {
            return Err(stage_source());
        }
        Ok(())
    }
}

impl Stage {
    pub(super) fn parse(mut fields: BTreeMap<String, String>) -> Result<Self> {
        let archive = fields.remove("--archive").map(PathBuf::from);
        let source_key_vault = backup_field(&mut fields, "--source-key-vault")?.into();
        let operation_id = backup_uuid(&backup_field(&mut fields, "--operation-id")?)?;
        let incarnation = backup_uuid(&backup_field(&mut fields, "--expected-incarnation")?)?;
        let revision = backup_field(&mut fields, "--expected-revision")?.parse::<u64>()
            .ok().filter(|revision| *revision != 0).ok_or_else(arguments_error)?;
        let destination = HostedDatabase::parse(&mut fields)?;
        let source = match &destination.journal {
            HostedJournal::Bound(_) => {
                let journal = backup_field(&mut fields, "--source-journal")?;
                let cell = backup_uuid(&backup_field(&mut fields, "--source-cell-id")?)?;
                let mut objects = rtdb_s3::S3Config::new(backup_field(&mut fields, "--source-bucket")?);
                objects.region = fields.remove("--source-region");
                objects.endpoint = fields.remove("--source-s3-endpoint");
                Some(BoundSource { journal: crate::config::JournalFile::read(Path::new(&journal))?, cell, objects })
            }
            HostedJournal::Consensus { .. } if archive.is_some() => None,
            HostedJournal::Consensus { .. } => return Err(arguments_error()),
        };
        if !fields.is_empty() {
            return Err(arguments_error());
        }
        let operation = Operation { predecessor: Binding { incarnation, revision }, operation_id };
        Ok(Self { archive, source_key_vault, source, operation, destination })
    }

    pub(super) async fn run(self) -> Result<Value> {
        let authority = activation::installed(None).await?
            .ok_or_else(|| Anomaly::incorrect("rtdb/backup-stage-authority", "Configure the independent activation journal reader"))?;
        self.run_with_authority(&authority).await
    }

    pub(super) async fn run_with_authority(self, authority: &ActivationAuthority) -> Result<Value> {
        let (backup, proof) = self.select_backup(authority).await?;
        let manifest = backup.manifest_sha256();
        let source_lsn = backup.source_lsn();
        let signed_source = backup.signed_source_cut();
        if backup.source_basis().incarnation() != *self.operation.predecessor.incarnation.as_bytes() {
            return Err(stage_source());
        }
        let candidate = Candidate::pending(authority, &self.destination.name, self.operation, source_lsn, signed_source).await?;
        let evidence = KeyEvidence {
            generation: 1,
            authority_sha256: authority.connection_digest()?,
        };
        let hold = candidate.intent.archive_key_hold(&backup, evidence)?;
        let root = rtdb_storage::ObjectKey::new("multi")?;
        let remotes = BTreeMap::new();
        let inventory = self.destination.objects.versioned_inventory(&root, &remotes).await?;
        inventory.require_versioned().await?;
        let keys = Arc::new(FileKms::open(&self.destination.key_vault, || SystemClock.now().0)?);
        let mut order = StagingOrder {
            intent: candidate.intent.clone(), key_hold: hold,
            destination_journal_sha256: self.destination.journal.connection_digest()?,
            vault_identity: keys.enroll_recovery_vault().await?,
            tracked_uploads: true,
            lineage: proof.as_deref().map(LineageObject::describe),
        };
        let io = IoRegion::new();
        let mut writer_io = IoRegion::new();
        let installed = async {
            let store = self.destination.objects.open(&root, &remotes, Arc::clone(&io)).await?;
            if let Some(prior) = read_staging_order(store.as_ref(), hold.authority, candidate.incarnation).await? {
                order.tracked_uploads = prior.tracked_uploads;
                if prior != order { return Err(stage_source()); }
            }
            let encoded = serde_json::to_vec(&order).map_err(|_| stage_source())?;
            store.put(&staging_key(hold.authority, candidate.incarnation)?, Bytes::from(encoded)).await?;
            Candidate::pending(authority, &self.destination.name, self.operation, source_lsn, signed_source).await?;
            super::held_objects::require_staging_open(store.as_ref(), hold).await?;
            let uploads = order.tracked_uploads.then(|| inventory.staging_uploads(hold.authority, candidate.incarnation)).transpose()?;
            let (store, can_write): (Arc<dyn ObjectStore>, bool) = if let Some(uploads) = &uploads {
                match uploads.begin().await? {
                    Some(writer) => {
                        Arc::get_mut(&mut writer_io).expect("the staging region is private").track_publications(writer);
                        (self.destination.objects.open_cell(&root, &remotes, Arc::clone(&writer_io)).await?, true)
                    }
                    None => (store, false),
                }
            } else {
                (store, true)
            };
            if let Some(lineage) = order.lineage {
                if can_write {
                    let bytes = proof.as_ref().ok_or_else(stage_source)?.clone();
                    store.put(&lineage.key(candidate.incarnation, manifest)?, bytes).await?;
                }
                lineage.read(candidate.incarnation, manifest, store.as_ref(), None).await?;
            }
            let (mut database, journal) = self.destination.open(candidate.incarnation, candidate.scope, store, keys.clone(), can_write).await?;
            match journal.head(database.journal_stream()).await {
                Ok(Lsn(0)) | Err(JournalError::NotFound) if can_write => database.create().await?,
                Ok(Lsn(0)) | Err(JournalError::NotFound) => return Err(stage_closed()),
                Ok(_) => (),
                Err(error) => return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/journal-unavailable", error.to_string())),
            }
            let installed = async {
                // A restore that crashed before writing its custody hold needs the writer to finish it.
                let held = database.installed_backup().await?.is_some() && database.installed_hold().await?.is_some();
                if !held {
                    if !can_write { return Err(stage_closed()); }
                    acquire_writer(&mut database).await?;
                }
                database.install_portable_backup_holding_key(backup, hold).await
            }.await;
            let stopped = database.shutdown_writer().await;
            let installed = installed?;
            stopped?;
            if candidate.intent.installed_key_hold(&installed, evidence)? != hold {
                return Err(stage_source());
            }
            keys.require_recovery_key(hold).await?;
            if let Some(uploads) = uploads {
                uploads.close().await?;
            }
            Candidate::pending(authority, &self.destination.name, self.operation, source_lsn, signed_source).await?;
            Ok::<_, Anomaly>(installed)
        }.await;
        writer_io.close_and_wait().await;
        io.close_and_wait().await;
        let installed = installed?;
        serde_json::to_value(StageReceipt {
            source_incarnation: installed.source_incarnation(),
            source_lsn: installed.source_lsn().0,
            source_position: installed.source_basis().position(),
            destination_incarnation: candidate.incarnation,
            destination_cell: candidate.cell,
            destination_position: installed.destination_basis().position(),
            manifest_sha256: digest_hex(&installed.manifest_sha256()),
            intent: candidate.intent,
            key_hold: hold,
            object_namespace: Some(inventory.namespace().clone()),
        }).map_err(|error| Anomaly::fault("rtdb/backup-stage-receipt", error.to_string()))
    }

    async fn select_backup(&self, authority: &ActivationAuthority) -> Result<(VerifiedBackup, Option<Bytes>)> {
        let keys = Arc::new(FileKms::open(&self.source_key_vault, || SystemClock.now().0)?);
        let Some(source) = &self.source else {
            let archive = Bytes::from(read_archive(self.archive.as_deref().ok_or_else(arguments_error)?)?);
            let backup = PortableBackup::verify(&archive, keys).await?;
            if backup.authenticated_cut().is_none() { return Err(stage_source()); }
            let proof = backup.lineage_proof_bytes(&archive)?.map(|proof| archive.slice_ref(proof));
            return Ok((backup, proof));
        };
        let name = &self.destination.name;
        let incarnation = self.operation.predecessor.incarnation;
        let floor = authority.recovery_signed_floor(name, self.operation).await?;
        let (journal, root) = root_stream::connect_reader_binding(&source.journal).await?;
        if !authority.control_anchor().is_some_and(|control| control.independent_of(journal.anchor())) {
            return Err(stage_source());
        }
        let stream = root.lookup(&BindingKey::Incarnation { incarnation }).await?.ok_or_else(stage_source)?;
        let scope = ActivationScope::for_cell(authority.identity(), name, Some(source.cell))?;
        let io = IoRegion::new();
        let selected = async {
            let root = rtdb_storage::ObjectKey::new("multi")?;
            let store = source.objects.open(&root, &BTreeMap::new(), Arc::clone(&io)).await?;
            let source = SalvageSource { journal: &journal, stream, database: incarnation, activation_scope: Some(scope), kms: keys, store: store.as_ref() };
            let portable = match &self.archive {
                Some(path) => vec![PortableBackup::verify_history(&read_archive(path)?, &source).await?],
                None => Vec::new(),
            };
            let chosen = RecoveryBackup::select(&source, floor.map_or(Lsn(0), |cut| cut.through), portable).await?;
            if let Some(floor) = floor {
                let prefix = chosen.archive().prefix_root(floor.through).map_err(|_| stage_source())?;
                if floor.journal != journal.anchor().journal().0 || floor.stream != stream || prefix != floor.root {
                    return Err(stage_source());
                }
            }
            let mut proof = Vec::new();
            chosen.archive().write_to(&mut proof).map_err(io_error)?;
            Ok((chosen.into_backup(), Some(Bytes::from(proof))))
        }.await;
        io.close_and_wait().await;
        selected
    }
}

impl Candidate {
    async fn pending(
        authority: &ActivationAuthority, name: &str, operation: Operation, source_lsn: Lsn,
        signed_source: Option<SignedApplicationCut>,
    ) -> Result<Self> {
        let Status::Pending { intent, candidate: incarnation, sealed_segment_end, sealed_source, installation: None, .. } =
            authority.recovery_status(name, operation).await?
        else {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/backup-stage-intent", "Staging requires a pending recovery before installation is recorded"));
        };
        if intent.loss_policy == LossPolicy::Lossless
            && (sealed_segment_end != Some(source_lsn) || sealed_source != signed_source)
        {
            return Err(stage_source());
        }
        let cell = intent.destination_cell.ok_or_else(|| Anomaly::incorrect(
            "rtdb/backup-stage-cell", "Hosted staging requires a recovery intent with a destination cell",
        ))?;
        let intent = Intent {
            authority_id: authority.identity(),
            database: name.to_owned(),
            expected: operation.predecessor,
            operation_id: operation.operation_id,
            cell: Some(cell),
        };
        let scope = intent.scope()?;
        Ok(Candidate { incarnation, cell, scope, intent })
    }
}

async fn acquire_writer(database: &mut MultiDatabase) -> Result<()> {
    let live = BTreeSet::from([Ipv4Addr::LOCALHOST.into()]);
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            if matches!(database.tick(&live).await?, Role::Writer(_)) {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.map_err(|_| Anomaly::new(
        AnomalyCategory::Busy, "rtdb/backup-writer", "The staged Multi writer lease did not become available",
    ))?
}

fn stage_source() -> Anomaly {
    Anomaly::incorrect("rtdb/backup-stage-source", "The archive does not match the recovery's predecessor or sealed final cut")
}

fn stage_closed() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/backup-stage-closed", "The original provider has closed staging uploads for this candidate")
}
