use std::{future::Future, time::Instant};

use bytes::Bytes;
use rtdb_stream_journal::{Lsn, StreamJournal};
use rtdb_db::{PreparedAttachmentReadback, PreparedBackupFiles, PreparedCheckpointCache, PreparedRecoveryBackup, PreparedReplaySource, SalvageEvidence};
use rtdb_crypt::{Generation, RecoveryKeyHold};
use rtdb_lineage::{HistoryId, SignedApplicationCut};
use rtdb_storage::{ObjectKey, ObjectObservation};
use rtdb_types::{PhysicalObjectVersion, S3ObjectNamespace};
use tokio::sync::{Semaphore, SemaphorePermit};

use crate::multi::activation::{
    ActivationAuthority, Binding,
    operator::attestation::{Intent, KeyEvidence},
    recovery::{InstallationSource, LossPolicy, Operation, PreparedMove, SourceAdmission, Status},
};

use super::*;
use super::held_objects::prepared_inputs::PreparedInputPlan;
use super::lineage::{HeldLineage, LineageObject, PreparedLineage};
pub(super) use pages::{ReservedPageKeys, page_key_abandonment};

mod prestage;
mod reserve;
mod pages;

#[derive(Clone, Debug)]
pub(super) struct Stage {
    pub(super) archive: Option<PathBuf>,
    pub(super) source_key_vault: PathBuf,
    pub(super) source: BoundSource,
    pub(super) operation: Operation,
    pub(super) destination: HostedDatabase,
}

pub(super) struct StageAdmission<'a> {
    installations: &'a Semaphore,
    custody: Arc<IoRegion>,
    permit: Option<SemaphorePermit<'a>>,
}

impl<'a> StageAdmission<'a> {
    pub(super) fn new(installations: &'a Semaphore, custody: Arc<IoRegion>) -> Self {
        Self { installations, custody, permit: None }
    }

    async fn acquire(&mut self) {
        self.permit = Some(self.installations.acquire().await.expect("installation admission is open"));
    }
}

#[derive(Clone, Debug)]
pub(super) struct BoundSource {
    pub(super) journal: crate::config::JournalFile,
    pub(super) cell: Uuid,
    pub(super) objects: rtdb_s3::S3Config,
}

const MAX_STAGING_ORDER: usize = 4096;
const DESTINATION_GENERATION: u64 = 1;

struct SelectedBackup {
    backup: VerifiedBackup,
    proof: Bytes,
    prepared: Option<PreparedSelection>,
    source: InstallationSource,
    page_keys: Option<ReservedPageKeys>,
}

struct PreparedSelection {
    prefix: PreparedLineage,
    replay_base: PhysicalObjectVersion,
}

struct StageTarget {
    evidence: KeyEvidence,
    journal_sha256: [u8; 32],
    vault_identity: Uuid,
}

impl StageTarget {
    fn order(&self, candidate: &Candidate, selected: &SelectedBackup) -> Result<StagingOrder> {
        Ok(StagingOrder {
            intent: candidate.intent.clone(), key_hold: candidate.intent.archive_key_hold(&selected.backup, self.evidence)?,
            destination_journal_sha256: self.journal_sha256, vault_identity: self.vault_identity,
            lineage: LineageObject::describe(&selected.proof),
            prefix: selected.prepared.as_ref().map(|prepared| prepared.prefix.clone()),
            source: selected.source,
        })
    }
}

struct Candidate {
    incarnation: Uuid,
    cell: Uuid,
    scope: ActivationScope,
    intent: Intent,
    grants_closed: bool,
    loss_policy: LossPolicy,
    sealed_end: Option<Lsn>,
    sealed_source: Option<SignedApplicationCut>,
    prepared_move: Option<PreparedMove>,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StageReceipt {
    source_incarnation: Uuid,
    source_lsn: u64,
    pub(super) source_position: u64,
    destination_incarnation: Uuid,
    destination_cell: Uuid,
    destination_position: u64,
    pub(super) manifest_sha256: String,
    pub(super) intent: Intent,
    pub(super) key_hold: RecoveryKeyHold,
    pub(super) object_namespace: S3ObjectNamespace,
    pub(super) source: InstallationSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) page_history: Option<HistoryId>,
}

struct StagedInstallation {
    receipt: StageReceipt,
    source: SignedApplicationCut,
    uploads: Option<rtdb_s3::StagingUploads>,
    journal: Arc<StreamJournal>,
}

impl StagedInstallation {
    async fn finish(self, authority: &ActivationAuthority) -> Result<StageReceipt> {
        let intent = &self.receipt.intent;
        let operation = Operation { predecessor: intent.expected, operation_id: intent.operation_id };
        Candidate::pending(authority, &intent.database, operation, self.source).await?;
        if let Some(uploads) = self.uploads {
            uploads.close().await?;
        }
        let stream = rtdb_stream_journal::StreamId(intent.incarnation.as_u128());
        let view = self.journal.retained_prefix(stream).await.map_err(stage_journal_error)?;
        if view.floor != Lsn(1) || view.head != Lsn(2) {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/backup-installation-changed",
                "The destination journal advanced while staging uploads closed"));
        }
        Candidate::pending(authority, &intent.database, operation, self.source).await?;
        Ok(self.receipt)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StagingOrder {
    pub(super) intent: Intent,
    pub(super) key_hold: RecoveryKeyHold,
    pub(super) destination_journal_sha256: [u8; 32],
    pub(super) vault_identity: Uuid,
    pub(super) lineage: LineageObject,
    pub(super) prefix: Option<PreparedLineage>,
    pub(super) source: InstallationSource,
}

fn staging_key(authority: Uuid, candidate: Uuid) -> Result<rtdb_storage::ObjectKey> {
    Ok(rtdb_storage::ObjectKey::new(format!("recovery-custody/{authority}/{candidate}/staging"))?)
}

pub(super) async fn read_staging_order(
    store: &dyn ObjectStore, authority: Uuid, candidate: Uuid,
) -> Result<Option<StagingOrder>> {
    if let Some(order) = read_saved_order(store, authority, candidate).await? { return Ok(Some(order)); }
    let archive = rtdb_s3::StagingUploads::archive_key(authority, candidate)?;
    let length = match store.head_fresh(&archive).await {
        Ok(meta) if meta.size == 0 => return Ok(None),
        Ok(meta) if meta.size > 4 => meta.size,
        Ok(_) => return Err(stage_source()),
        Err(rtdb_storage::Error::MissingObject(_)) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let prefix = store.get_range(&archive, 0..4).await?;
    let size = order_size(&prefix)? as u64;
    if size + 4 >= length { return Err(stage_source()); }
    let order = store.get_range(&archive, 4..(4 + size)).await?;
    serde_json::from_slice(&order).map(Some).map_err(|_| stage_source())
}

async fn read_saved_order(store: &dyn ObjectStore, authority: Uuid, candidate: Uuid) -> Result<Option<StagingOrder>> {
    super::held_objects::read_provider_record(store, &staging_key(authority, candidate)?, MAX_STAGING_ORDER).await
}

pub(super) async fn save_staging_order(store: &dyn ObjectStore, uploads: &rtdb_s3::StagingUploads, order: &StagingOrder) -> Result<()> {
    let hold = order.key_hold;
    let candidate = hold.generation.database;
    if let Some(observed) = read_saved_order(store, hold.authority, candidate).await? {
        return if observed == *order { Ok(()) } else { Err(stage_source()) };
    }
    let encoded = serde_json::to_vec(order).map_err(|_| stage_source())?;
    let written = uploads.choose_order(Bytes::from(encoded)).await;
    match read_saved_order(store, hold.authority, candidate).await? {
        Some(observed) if observed == *order => Ok(()),
        Some(_) => Err(stage_source()),
        None => { written?; Err(stage_closed()) }
    }
}

impl StageReceipt {
    pub(super) async fn require_pending(&self, authority: &ActivationAuthority, installed: &rtdb_db::InstalledBackup) -> Result<()> {
        let operation = Operation { predecessor: self.intent.expected, operation_id: self.intent.operation_id };
        let source = installed.signed_source_cut();
        let candidate = Candidate::pending(authority, &self.intent.database, operation, source).await?;
        if candidate.intent != self.intent || authority.connection_digest()? != self.key_hold.authority_sha256 {
            return Err(stage_source());
        }
        Ok(())
    }
}

pub(super) async fn phase<T>(operation_id: Uuid, name: &'static str, work: impl Future<Output = Result<T>>) -> Result<T> {
    let started = Instant::now();
    let result = work.await;
    tracing::info!(target: "rtdb::recovery", %operation_id, phase = name, elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
        succeeded = result.is_ok(), "recovery phase");
    result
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
        let journal = backup_field(&mut fields, "--source-journal")?;
        let cell = backup_uuid(&backup_field(&mut fields, "--source-cell-id")?)?;
        let mut objects = rtdb_s3::S3Config::new(backup_field(&mut fields, "--source-bucket")?);
        objects.region = fields.remove("--source-region");
        objects.endpoint = fields.remove("--source-s3-endpoint");
        let source = BoundSource {
            journal: crate::config::JournalFile::read(Path::new(&journal))?,
            cell, objects,
        };
        if !fields.is_empty() {
            return Err(arguments_error());
        }
        let operation = Operation { predecessor: Binding { incarnation, revision }, operation_id };
        Ok(Self { archive, source_key_vault, source, operation, destination })
    }

    pub(super) async fn run(self) -> Result<Value> {
        let authority = ActivationAuthority::for_bound_cell_operator(&self.destination.journal).await?;
        self.run_with_authority(&authority).await
    }

    pub(super) async fn run_with_authority(self, authority: &ActivationAuthority) -> Result<Value> {
        serde_json::to_value(self.stage(authority).await?)
            .map_err(|error| Anomaly::fault("rtdb/backup-stage-receipt", error.to_string()))
    }

    pub(super) async fn stage(self, authority: &ActivationAuthority) -> Result<StageReceipt> {
        self.stage_with_checkpoints(authority, None, None).await
    }

    pub(super) async fn stage_with_checkpoints(
        self, authority: &ActivationAuthority, checkpoints: Option<Arc<PreparedCheckpointCache>>,
        mut admission: Option<StageAdmission<'_>>,
    ) -> Result<StageReceipt> {
        if let Some(admission) = &mut admission { admission.acquire().await; }
        phase(self.operation.operation_id, "stage_total", async {
            self.install(authority, checkpoints, admission.as_mut()).await?.finish(authority).await
        }).await
    }

    async fn install(
        self, authority: &ActivationAuthority, checkpoints: Option<Arc<PreparedCheckpointCache>>,
        mut admission: Option<&mut StageAdmission<'_>>,
    ) -> Result<StagedInstallation> {
        if !self.source.journal.anchor.independent_of(&self.destination.journal.anchor) {
            return Err(stage_source());
        }
        let journal = root_stream::connect_journal(&self.destination.journal)?;
        let evidence = KeyEvidence {
            generation: DESTINATION_GENERATION,
            authority_sha256: authority.connection_digest()?,
        };
        let root = rtdb_storage::ObjectKey::new("multi")?;
        let remotes = BTreeMap::new();
        let inventory = self.destination.objects.versioned_inventory(&root, &remotes).await?;
        inventory.require_versioned().await?;
        let keys = Arc::new(FileKms::open(&self.destination.key_vault, || SystemClock.now().0)?);
        let target = StageTarget {
            evidence, journal_sha256: activation::destination::DestinationJournal::bound_digest(&self.destination.journal)?,
            vault_identity: keys.enroll_recovery_vault().await?,
        };
        let io = IoRegion::new();
        let mut writer_io = IoRegion::new();
        let installed = async {
            let store = self.destination.objects.open(&root, &remotes, Arc::clone(&io)).await?;
            let objects = activation::commission_storage_namespace(store.as_ref()).await?;
            let durability = activation::HostedDurability::new(
                journal.anchor(), objects, activation::HostedDurability::vault_namespace(target.vault_identity),
            )?;
            let destination = authority.prepare_hosted_destination(&self.destination.name, self.operation, &journal, durability).await?;
            let candidate = Candidate::load(authority, &self.destination.name, self.operation).await?;
            if !candidate.grants_closed || candidate.loss_policy == LossPolicy::Lossless && candidate.sealed_source.is_none() {
                return Err(stage_source());
            }
            let page_history = if candidate.loss_policy == LossPolicy::Lossless {
                authority.portable_page_history(&self.destination.name, self.operation.predecessor).await?
            } else {
                None
            };
            let uploads = inventory.staging_uploads(authority.identity(), candidate.incarnation)?;
            if let Some(order) = read_saved_order(store.as_ref(), authority.identity(), candidate.incarnation).await?
                && let Some(prefix) = &order.prefix
            {
                if order.intent != candidate.intent || order.destination_journal_sha256 != target.journal_sha256
                    || order.vault_identity != target.vault_identity || order.source != InstallationSource::Backup
                {
                    return Err(stage_source());
                }
                let hold = order.key_hold;
                super::held_objects::require_staging_open(store.as_ref(), hold).await?;
                let (database, _) = self.destination.open(candidate.incarnation, candidate.scope, store.clone(), keys.clone())?;
                let database = database.with_staged_prepared_restore();
                if let Some(checked) = database.inspect_prepared_backup_custody(None, None, PreparedAttachmentReadback::Observe).await? {
                    let installed = checked.installation;
                    let source = installed.signed_source_cut();
                    let journal_hold = checked.hold.ok_or_else(stage_source)?;
                    candidate.check_cut(source)?;
                    if journal_hold.id != self.operation.operation_id
                        || installed.signed_installation_anchor().is_none_or(|anchor| anchor.position != journal_hold.checkpoint.at)
                        || checked.generation != hold.generation
                        || candidate.intent.installed_key_hold(&installed, evidence)? != hold
                    {
                        return Err(stage_source());
                    }
                    let (_, lineage) = order.lineage.read(candidate.incarnation, installed.manifest_sha256(), store.as_ref(), None).await?;
                    let (metadata, suffix) = PreparedRecoveryBackup::read_lineage(&lineage)?;
                    let application = ApplicationStream { anchor: &self.source.journal.anchor, stream: source.stream };
                    suffix.verify(application.anchor).map_err(|_| stage_source())?;
                    if metadata != prefix.metadata()? || SignedApplicationCut::verify(suffix.cut(), application)? != source
                        || prefix.cut.journal != source.journal || prefix.cut.stream != source.stream
                        || prefix.cut.through != suffix.prefix().end()
                        || prefix.cut.root != suffix.prefix().root().map_err(|_| stage_source())?
                    {
                        return Err(stage_source());
                    }
                    prefix.require_version(candidate.incarnation, store.as_ref(), None).await?;
                    keys.require_recovery_key(hold).await?;
                    Candidate::pending(authority, &self.destination.name, self.operation, source).await?;
                    let page_history = self.verify_staged_page_keys(
                        store.clone(), keys.as_ref(), candidate.incarnation, &installed, page_history,
                    ).await?;
                    let uploads = (!uploads.is_closed().await?).then_some(uploads);
                    return Ok((candidate, installed, hold, order.source, uploads, page_history));
                }
            }
            let prepared = PreparedBackupFiles {
                store: &store, keys: keys.clone(),
                generation: Generation { database: candidate.incarnation, number: evidence.generation },
                checkpoints: checkpoints.as_deref(),
            };
            let retained = PreparedInputPlan::read(store.as_ref(), authority.identity(), candidate.incarnation).await?;
            let pinned = retained.map(|plan| inventory.pinned_read_store(&[plan.source_archive, plan.replay_base])).transpose()?;
            let (selected, archive_version) = phase(self.operation.operation_id, "select_source",
                Box::pin(self.select_backup(authority, &candidate, &target, &uploads, &prepared, pinned.as_deref())),
            ).await?;
            let order = target.order(&candidate, &selected)?;
            if let Some(prefix) = &order.prefix {
                prefix.require_version(candidate.incarnation, store.as_ref(), None).await?;
            }
            let SelectedBackup { mut backup, proof, source, prepared: selection, page_keys } = selected;
            let manifest = backup.manifest_sha256();
            let signed_source = backup.signed_source_cut();
            if backup.source_basis().incarnation() != *self.operation.predecessor.incarnation.as_bytes() {
                return Err(stage_source());
            }
            candidate.check_cut(signed_source)?;
            let hold = order.key_hold;
            save_staging_order(store.as_ref(), &uploads, &order).await?;
            Candidate::pending(authority, &self.destination.name, self.operation, signed_source).await?;
            super::held_objects::require_staging_open(store.as_ref(), hold).await?;
            let (store, can_write): (Arc<dyn ObjectStore>, bool) = match uploads.begin().await? {
                Some(writer) => {
                    Arc::get_mut(&mut writer_io).expect("the staging region is private").track_publications(writer);
                    (self.destination.objects.open_cell(&root, &remotes, Arc::clone(&writer_io)).await?, true)
                }
                None => (store.clone(), false),
            };
            if can_write {
                store.put(&order.lineage.key(candidate.incarnation, manifest)?, proof).await?;
            }
            let (lineage_version, _) = order.lineage.read(candidate.incarnation, manifest, store.as_ref(), None).await?;
            let stage_pages = || self.stage_page_keys(
                store.clone(), keys.as_ref(), candidate.incarnation, &backup, page_history, page_keys.as_ref(), &uploads, can_write,
            );
            let prepared_pages = if let Some(selection) = selection {
                let staged_pages = stage_pages().await?;
                let (image, files) = backup.prepared_object_versions(&prepared).await?;
                let plan = PreparedInputPlan {
                    key_hold: hold, source_archive: archive_version, replay_base: selection.replay_base,
                    image, files,
                    lineage: HeldLineage {
                        object: order.lineage, manifest, version: lineage_version, prefix: Some(selection.prefix),
                    },
                };
                plan.targets(&inventory, &uploads, true)?;
                let plan = plan.save(prepared.store.as_ref()).await?;
                let custody = admission.as_ref().map(|admission| inventory.clone().with_io_region(Arc::clone(&admission.custody)));
                let custody = custody.as_ref().unwrap_or(&inventory);
                if let Some(admission) = &mut admission { admission.permit = None; }
                phase(self.operation.operation_id, "retain_prepared_inputs", async {
                    for (key, version) in plan.targets(custody, &uploads, candidate.prepared_move.is_none())? {
                        Candidate::pending(authority, &self.destination.name, self.operation, signed_source).await?;
                        #[cfg(test)]
                        tracing::debug!(target: "rtdb::recovery", "Admitted prepared hold request");
                        custody.acquire_legal_hold(&key, version).await?;
                    }
                    Ok(())
                }).await?;
                if let Some(admission) = &mut admission { admission.acquire().await; }
                keys.retain_recovery_key(hold).await?;
                keys.require_recovery_key(hold).await?;
                Candidate::pending(authority, &self.destination.name, self.operation, signed_source).await?;
                tracing::info!(target: "rtdb::recovery", operation_id = %self.operation.operation_id,
                    "Retained destination restore point");
                staged_pages
            } else {
                None
            };
            let mut database = phase(self.operation.operation_id, "bootstrap_destination", async {
                let (database, journal) = self.destination.open(candidate.incarnation, candidate.scope, store.clone(), keys.clone())?;
                let database = database.with_stream_genesis(destination.stream.genesis)?
                    .with_prepared_checkpoints(checkpoints.clone()).with_staged_prepared_restore();
                match journal.head(database.journal_stream()).await {
                    Ok(Lsn(0)) | Err(JournalError::NotFound) if can_write => database.create().await?,
                    Ok(Lsn(0)) | Err(JournalError::NotFound) => return Err(stage_closed()),
                    Ok(_) => (),
                    Err(error) => return Err(stage_journal_error(error)),
                }
                Ok(database)
            }).await?;
            let staged_pages = if order.prefix.is_some() { prepared_pages } else { stage_pages().await? };
            if let Some((commitment, unreadable_by)) = staged_pages { backup.bind_page_custody(commitment, unreadable_by); }
            let installed = phase(self.operation.operation_id, "install_destination", async {
                let held = database.installed_backup().await?.is_some() && database.installed_hold().await?.is_some();
                if !held {
                    if !can_write { return Err(stage_closed()); }
                    database.begin_staged_restore(self.operation.operation_id).await?;
                }
                database.install_portable_backup_holding_key(backup, hold).await
            }).await;
            let stopped = database.shutdown_writer().await;
            let installed = installed?;
            stopped?;
            let held = database.installed_hold().await?.filter(|held| held.id == self.operation.operation_id)
                .ok_or_else(stage_source)?;
            if installed.signed_installation_anchor().is_none_or(|anchor| anchor.position != held.checkpoint.at) {
                return Err(stage_source());
            }
            if candidate.intent.installed_key_hold(&installed, evidence)? != hold {
                return Err(stage_source());
            }
            keys.require_recovery_key(hold).await?;
            Ok::<_, Anomaly>((candidate, installed, hold, source, Some(uploads), page_history))
        }.await;
        writer_io.close_and_wait().await;
        io.close_and_wait().await;
        let (candidate, installed, hold, source, uploads, page_history) = installed?;
        let receipt = StageReceipt {
            source_incarnation: installed.source_incarnation(),
            source_lsn: installed.source_lsn().0,
            source_position: installed.source_basis().position(),
            destination_incarnation: candidate.incarnation,
            destination_cell: candidate.cell,
            destination_position: installed.destination_basis().position(),
            manifest_sha256: digest_hex(&installed.manifest_sha256()),
            intent: candidate.intent,
            key_hold: hold,
            object_namespace: inventory.namespace().clone(),
            source,
            page_history,
        };
        Ok(StagedInstallation { receipt, source: installed.signed_source_cut(), uploads, journal })
    }

    async fn select_backup(
        &self, authority: &ActivationAuthority, candidate: &Candidate, target: &StageTarget,
        uploads: &rtdb_s3::StagingUploads, prepared: &PreparedBackupFiles<'_>,
        pinned: Option<&dyn ObjectStore>,
    ) -> Result<(SelectedBackup, PhysicalObjectVersion)> {
        let store = prepared.store.as_ref();
        let archive_store = pinned.unwrap_or(store);
        let source = &self.source;
        let name = &self.destination.name;
        let incarnation = self.operation.predecessor.incarnation;
        let anchor = &source.journal.anchor;
        let (selected, floor) = authority.hosted_recovery_source(name, self.operation, source.cell, anchor).await?;
        let application = ApplicationStream { anchor, stream: selected.stream };
        let boundary = SourceBoundary {
            floor,
            minimum: selected.minimum_head.max(candidate.sealed_end.unwrap_or(Lsn(0))),
        };
        let verify = SourceVerification {
            database: incarnation, application, key_vault: &self.source_key_vault,
            candidate, target, boundary, prepared, uploads, archive_store,
        };
        if let Some(prepared_move) = &candidate.prepared_move {
            let Some(SourceAdmission::Reserved(reserved)) = &prepared_move.admission else { return Err(stage_source()); };
            candidate.check_cut(reserved.cut)?;
            if reserved.archive_bytes > PortableBackup::MAX_BYTES + ReservedPageKeys::MAX_FRAME { return Err(stage_source()); }
            let selected = phase(self.operation.operation_id, "open_reserved_tail", async {
                let package = uploads.read_reserved_archive(&reserved.archive, reserved.archive_bytes).await?;
                let (package, page_keys) = ReservedPageKeys::split(&package)?;
                if package.len() > PortableBackup::MAX_BYTES { return Err(stage_source()); }
                let mut selected = verify.open_prepared(package, None).await?;
                selected.page_keys = page_keys;
                Ok::<_, Anomaly>(selected)
            }).await?;
            tracing::info!(target: "rtdb::recovery", operation_id = %self.operation.operation_id,
                "Opened reserved destination restore point");
            return Ok((selected, reserved.archive.clone()));
        }
        let archive_key = uploads.source_archive_key();
        let saved = read_staged_source(archive_store, archive_key).await?;
        if let Some(bytes) = saved {
            let selected = verify.open(bytes.value, None).await?;
            return Ok((selected, bytes.version.ok_or_else(stage_source)?));
        }
        if pinned.is_some() { return Err(stage_source()); }
        let keys = Arc::new(FileKms::open(&self.source_key_vault, || SystemClock.now().0)?);
        let supplied = self.archive.as_deref().map(read_archive).transpose()?;
        let portable = match &supplied {
            Some(bytes) => Some(phase(self.operation.operation_id, "verify_portable_backup",
                PortableBackup::verify_history_for(bytes, incarnation, application, keys.clone())).await?),
            None => None,
        };
        let exact_archive = candidate.loss_policy == LossPolicy::Lossless && portable.as_ref().is_some_and(|archive| {
            verify_selected_cut(archive, application, candidate, boundary).is_ok()
        });
        let scope = ActivationScope::for_cell(authority.identity(), name, Some(source.cell))?;
        if candidate.loss_policy == LossPolicy::AcceptUnknownTail {
            phase(self.operation.operation_id, "drain_source_grants", authority.wait_recovery_grants_drained(name, self.operation)).await?;
        }
        let io = IoRegion::new();
        let mut evidence = SalvageEvidence::default();
        let selected: Result<(Bytes, InstallationSource, Option<(PreparedSelection, PreparedRecoveryBackup)>)> = async {
            if exact_archive {
                return Ok((Bytes::from(supplied.ok_or_else(stage_source)?), InstallationSource::Backup, None));
            }
            let journal = root_stream::connect_journal(&source.journal)?;
            let root = rtdb_storage::ObjectKey::new("multi")?;
            let store = source.objects.open(&root, &BTreeMap::new(), Arc::clone(&io)).await?;
            let source = SalvageSource { journal: &journal, stream: application.stream, database: incarnation, activation_scope: Some(scope), kms: keys.clone(), store: store.as_ref() };
            if let Some(sealed) = candidate.sealed_source
                && let Some(base) = candidate.read_cutover_replay_metadata(prepared.store.as_ref(), uploads).await?
            {
                let (prestage::PreparedBase { prefix, .. }, image) = prestage::open_prepared_base(&base.value, prepared, candidate.replay_binding()?).await?;
                if prefix.floor == boundary.floor
                    && let Some((package, backup, _)) = phase(self.operation.operation_id, "replay_prepared_tail",
                        prepared.replay_bounded_tail(candidate.replay_binding()?, image, &source, sealed, &prefix.metadata()?, None, None),
                    ).await?
                {
                    let selection = PreparedSelection { prefix, replay_base: base.version.ok_or_else(stage_source)? };
                    return Ok((Bytes::from(package.into_bytes()), InstallationSource::Backup, Some((selection, backup))));
                }
            }
            let portable = portable.into_iter().collect();
            let prepared = (candidate.loss_policy == LossPolicy::Lossless).then_some(prepared);
            let (chosen, keeper) = RecoveryBackup::select_with_prepared_files(
                &source, boundary.minimum, portable, &mut evidence, prepared,
            ).await?;
            verify_selected_cut(&chosen, application, candidate, boundary)?;
            let attribution = match (candidate.loss_policy, keeper) {
                (LossPolicy::AcceptUnknownTail, Some(keeper)) => InstallationSource::Salvage {
                    keeper: Uuid::from_u128(keeper.keeper().0),
                },
                _ => InstallationSource::Backup,
            };
            let bytes = match (keeper, prepared) {
                (Some(_), _) => chosen.portable_package().await?.into_bytes(),
                (None, Some(prepared)) => match chosen.package_with_prepared_files(prepared).await? {
                    Some(package) => package.into_bytes(),
                    None => supplied.ok_or_else(stage_source)?,
                },
                (None, None) => supplied.ok_or_else(stage_source)?,
            };
            Ok((Bytes::from(bytes), attribution, None))
        }.await;
        io.close_and_wait().await;
        let (bytes, attribution, replayed) = selected?;
        let (order, replayed) = phase(self.operation.operation_id, "verify_staged_source", async {
            match replayed {
                Some((selection, backup)) => {
                    let selected = verify.prepared_backup(&bytes, selection, backup)?;
                    Ok((target.order(candidate, &selected)?, Some(selected)))
                }
                None => {
                    let selected = verify.full(&bytes, attribution, None).await?;
                    Ok((target.order(candidate, &selected)?, None))
                }
            }
        }).await?;
        let envelope = encode_staged_source(&order, bytes)?;
        Candidate::load(authority, name, self.operation).await?;
        let replayed = replayed.map(|backup| (backup, envelope.clone()));
        let write = uploads.choose_source_archive(envelope).await;
        match read_staged_source(store, archive_key).await? {
            Some(bytes) => {
                let version = bytes.version.ok_or_else(stage_source)?;
                let backup = match replayed {
                    Some((backup, chosen)) if bytes.value == chosen => backup,
                    _ => verify.open(bytes.value, Some(&evidence)).await?,
                };
                Ok((backup, version))
            }
            None => { write?; Err(stage_closed()) }
        }
    }
}

async fn read_staged_source(store: &dyn ObjectStore, key: &ObjectKey) -> Result<Option<ObjectObservation<Bytes>>> {
    match store.head_fresh(key).await {
        Ok(meta) if meta.size == 0 => Err(stage_closed()),
        Ok(meta) => {
            let size = usize::try_from(meta.size).ok()
                .filter(|size| *size <= PortableBackup::MAX_BYTES + MAX_STAGING_ORDER + 4).ok_or_else(stage_source)?;
            Ok(Some(store.observe_fresh_exact(key, size).await?))
        }
        Err(rtdb_storage::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

async fn read_pinned_replay_base(
    uploads: &rtdb_s3::StagingUploads, version: &PhysicalObjectVersion, size: usize,
) -> Result<Bytes> {
    if size > PortableBackup::MAX_BYTES + prestage::MAX_PREPARED_DESCRIPTOR + 4 { return Err(stage_source()); }
    uploads.read_replay_base(version, size).await
}

async fn read_replay_base(store: &dyn ObjectStore, key: &ObjectKey) -> Result<Option<Bytes>> {
    Ok(observe_replay_base(store, key).await?.map(|base| base.value))
}

async fn observe_replay_base(store: &dyn ObjectStore, key: &ObjectKey) -> Result<Option<ObjectObservation<Bytes>>> {
    match store.head_fresh(key).await {
        Ok(meta) if meta.size == 0 => Ok(None),
        Ok(meta) => {
            let size = usize::try_from(meta.size).ok()
                .filter(|size| *size <= PortableBackup::MAX_BYTES + prestage::MAX_PREPARED_DESCRIPTOR + 4).ok_or_else(stage_source)?;
            Ok(Some(store.observe_fresh_exact(key, size).await?))
        }
        Err(rtdb_storage::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn order_size(prefix: &[u8]) -> Result<usize> {
    let size = u32::from_be_bytes(prefix.try_into().map_err(|_| stage_source())?) as usize;
    if size == 0 || size > MAX_STAGING_ORDER { return Err(stage_source()); }
    Ok(size)
}

fn encode_staged_source(order: &StagingOrder, backup: Bytes) -> Result<Bytes> {
    let order = serde_json::to_vec(order).map_err(|_| stage_source())?;
    if order.len() > MAX_STAGING_ORDER { return Err(stage_source()); }
    let mut bytes = Vec::with_capacity(4 + order.len() + backup.len());
    bytes.extend_from_slice(&(order.len() as u32).to_be_bytes());
    bytes.extend_from_slice(&order);
    bytes.extend_from_slice(&backup);
    Ok(Bytes::from(bytes))
}

#[derive(Clone, Copy)]
struct SourceBoundary {
    floor: Option<SignedApplicationCut>,
    minimum: Lsn,
}

struct SourceVerification<'a> {
    database: Uuid,
    application: ApplicationStream<'a>,
    key_vault: &'a Path,
    candidate: &'a Candidate,
    target: &'a StageTarget,
    boundary: SourceBoundary,
    prepared: &'a PreparedBackupFiles<'a>,
    uploads: &'a rtdb_s3::StagingUploads,
    archive_store: &'a dyn ObjectStore,
}

impl SourceVerification<'_> {
    async fn open(&self, bytes: Bytes, evidence: Option<&SalvageEvidence>) -> Result<SelectedBackup> {
        let size = order_size(bytes.get(..4).ok_or_else(stage_source)?)?;
        let order: StagingOrder = serde_json::from_slice(bytes.get(4..(4 + size)).ok_or_else(stage_source)?)
            .map_err(|_| stage_source())?;
        let package = bytes.get((4 + size)..).ok_or_else(stage_source)?;
        let selected = if let Some(prefix) = &order.prefix {
            if order.source != InstallationSource::Backup { return Err(stage_source()); }
            self.open_prepared(package, Some(prefix)).await?
        } else {
            self.full(package, order.source, evidence).await?
        };
        if order != self.target.order(self.candidate, &selected)? { return Err(stage_source()); }
        if order.prefix.is_some() {
            tracing::info!(target: "rtdb::recovery", operation_id = %self.candidate.intent.operation_id,
                "Opened destination restore point");
        }
        Ok(selected)
    }

    async fn open_prepared(&self, package: &[u8], expected_prefix: Option<&PreparedLineage>) -> Result<SelectedBackup> {
        let binding = self.candidate.replay_binding()?;
        let base = self.candidate.read_cutover_replay_metadata(self.archive_store, self.uploads).await?
            .ok_or_else(stage_source)?;
        let (prestage::PreparedBase { prefix, attachments }, image) = prestage::open_prepared_base(&base.value, self.prepared, binding).await?;
        if expected_prefix.is_some_and(|expected| expected != &prefix) { return Err(stage_source()); }
        let attachments = if self.candidate.prepared_move.is_some() { Some(attachments.as_ref().ok_or_else(stage_source)?) } else { None };
        let backup = self.prepared.open_sealed_tail(binding, image, self.application, package, &prefix.metadata()?, attachments).await?;
        let selection = PreparedSelection { prefix, replay_base: base.version.ok_or_else(stage_source)? };
        self.prepared_backup(package, selection, backup)
    }

    fn prepared_backup(&self, bytes: &[u8], selection: PreparedSelection, backup: PreparedRecoveryBackup) -> Result<SelectedBackup> {
        if self.candidate.prepared_move.as_ref().is_some_and(|prepared| {
            selection.prefix.cut != prepared.watermark.cut || selection.replay_base != prepared.watermark.version
        }) { return Err(stage_source()); }
        verify_prepared_cut(&backup, &selection.prefix, self.application, self.candidate, self.boundary)?;
        let backup = backup.into_backup();
        let proof = Bytes::copy_from_slice(backup.lineage_proof_bytes(bytes)?);
        tracing::info!(target: "rtdb::recovery", operation_id = %self.candidate.intent.operation_id,
            lineage_bytes = proof.len(), "Verified prepared recovery lineage");
        Ok(SelectedBackup { backup, proof, prepared: Some(selection), source: InstallationSource::Backup, page_keys: None })
    }

    async fn full(
        &self, bytes: &[u8], source: InstallationSource, evidence: Option<&SalvageEvidence>,
    ) -> Result<SelectedBackup> {
        if let InstallationSource::Salvage { keeper } = source {
            if keeper.is_nil() || self.candidate.loss_policy != LossPolicy::AcceptUnknownTail { return Err(stage_source()); }
        }
        let keys = Arc::new(FileKms::open(self.key_vault, || SystemClock.now().0)?);
        let chosen = PortableBackup::verify_history_for(bytes, self.database, self.application, keys).await?;
        if let Some(evidence) = evidence { evidence.require_agreement(chosen.archive())?; }
        verify_selected_cut(&chosen, self.application, self.candidate, self.boundary)?;
        let backup = chosen.into_backup();
        let proof = Bytes::copy_from_slice(backup.lineage_proof_bytes(bytes)?);
        Ok(SelectedBackup { backup, proof, prepared: None, source, page_keys: None })
    }
}

fn verify_prepared_cut(
    chosen: &PreparedRecoveryBackup, prefix: &PreparedLineage, application: ApplicationStream<'_>, candidate: &Candidate,
    boundary: SourceBoundary,
) -> Result<()> {
    let cut = SignedApplicationCut::verify(chosen.cut(), application)?;
    candidate.check_cut(cut)?;
    if cut.through < boundary.minimum || prefix.floor != boundary.floor || chosen.prefix_cut()? != prefix.cut {
        return Err(stage_source());
    }
    Ok(())
}

fn verify_selected_cut(
    chosen: &RecoveryBackup, application: ApplicationStream<'_>, candidate: &Candidate,
    boundary: SourceBoundary,
) -> Result<()> {
    let cut = SignedApplicationCut::verify(chosen.cut(), application)?;
    candidate.check_cut(cut)?;
    if cut.through < boundary.minimum {
        return Err(Anomaly::incorrect("rtdb/lineage-floor", "The recovery cut precedes the published application floor"));
    }
    if let Some(floor) = boundary.floor {
        let root = chosen.archive().prefix_root(floor.through).map_err(|_| stage_source())?;
        if floor.journal != cut.journal || floor.stream != cut.stream || floor.root != root {
            return Err(stage_source());
        }
    }
    Ok(())
}

impl Candidate {
    async fn pending(
        authority: &ActivationAuthority, name: &str, operation: Operation, source: SignedApplicationCut,
    ) -> Result<Self> {
        let candidate = Self::load(authority, name, operation).await?;
        candidate.check_cut(source)?;
        Ok(candidate)
    }

    async fn load(authority: &ActivationAuthority, name: &str, operation: Operation) -> Result<Self> {
        let Status::Pending { intent, candidate: Some(incarnation), grants_closed, sealed_segment_end, sealed_source, prepared_move, installation: None, .. } =
            authority.recovery_status(name, operation).await?
        else {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/backup-stage-intent", "Staging requires a pending recovery before installation is recorded"));
        };
        let loss_policy = intent.loss_policy;
        let cell = intent.destination_cell.ok_or_else(|| Anomaly::incorrect(
            "rtdb/backup-stage-cell", "Hosted staging requires a recovery intent with a destination cell",
        ))?;
        let intent = Intent {
            authority_id: authority.identity(),
            database: name.to_owned(),
            expected: operation.predecessor,
            operation_id: operation.operation_id,
            cell: Some(cell),
            incarnation,
        };
        let scope = intent.scope()?;
        Ok(Candidate { incarnation, cell, scope, intent, grants_closed, loss_policy, sealed_end: sealed_segment_end, sealed_source, prepared_move })
    }

    async fn observe_replay_base(
        &self, store: &dyn ObjectStore, uploads: &rtdb_s3::StagingUploads,
    ) -> Result<Option<ObjectObservation<Bytes>>> {
        let Some(prepared) = &self.prepared_move else {
            return observe_replay_base(store, uploads.replay_base_key()).await;
        };
        let version = &prepared.watermark.version;
        let value = read_pinned_replay_base(uploads, version, prepared.watermark.bytes).await?;
        Ok(Some(ObjectObservation { value, version: Some(version.clone()) }))
    }

    async fn read_cutover_replay_metadata(
        &self, store: &dyn ObjectStore, uploads: &rtdb_s3::StagingUploads,
    ) -> Result<Option<ObjectObservation<Bytes>>> {
        let base = self.observe_replay_base(store, uploads).await?;
        if let Some(base) = &base {
            tracing::info!(target: "rtdb::recovery", operation_id = %self.intent.operation_id, bytes = base.value.len(), "Read prepared replay metadata");
        }
        Ok(base)
    }

    fn replay_binding(&self) -> Result<[u8; 32]> {
        let intent = serde_json::to_vec(&self.intent).map_err(|_| stage_source())?;
        Ok(Sha256::new().chain_update(b"rtdb.recovery.replay-base/v1\0").chain_update(intent).finalize().into())
    }

    fn check_cut(&self, source: SignedApplicationCut) -> Result<()> {
        if !self.grants_closed
            || (self.loss_policy == LossPolicy::Lossless && (self.sealed_end != Some(source.through) || self.sealed_source != Some(source)))
        {
            return Err(stage_source());
        }
        Ok(())
    }
}

#[cfg(test)]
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

fn stage_journal_error(error: JournalError) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/journal-unavailable", error.to_string())
}

fn stage_closed() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/backup-stage-closed", "The original provider has closed staging uploads for this candidate")
}

#[cfg(test)]
mod envelope_tests {
    use super::*;

    #[tokio::test]
    async fn signed_staging_order_survives_a_crash_after_archive_choice() {
        let authority = Uuid::new_v4();
        let intent = Intent {
            authority_id: authority,
            database: DEVELOPMENT_DATABASE.to_owned(),
            expected: Binding { incarnation: Uuid::new_v4(), revision: 1 },
            operation_id: Uuid::new_v4(),
            cell: Some(Uuid::new_v4()),
            incarnation: Uuid::new_v4(),
        };
        let candidate = intent.candidate().unwrap();
        let order = StagingOrder {
            key_hold: RecoveryKeyHold {
                authority, authority_sha256: [1; 32], operation: intent.operation_id,
                generation: Generation { database: candidate, number: 1 }, installation_sha256: [2; 32],
            },
            intent, destination_journal_sha256: [3; 32], vault_identity: Uuid::new_v4(),
            lineage: LineageObject::describe(b"certified history"),
            prefix: None,
            source: InstallationSource::Salvage { keeper: Uuid::new_v4() },
        };
        let mut retired = serde_json::to_value(&order).unwrap();
        retired.as_object_mut().unwrap().remove("lineage");
        assert!(serde_json::from_value::<StagingOrder>(retired).is_err());
        let mut implicit_source = serde_json::to_value(&order).unwrap();
        implicit_source.as_object_mut().unwrap().remove("source");
        assert!(serde_json::from_value::<StagingOrder>(implicit_source).is_err());
        let mut retired = serde_json::to_value(&order).unwrap();
        retired["tracked_uploads"] = json!(false);
        assert!(serde_json::from_value::<StagingOrder>(retired).is_err());
        let store = rtdb_storage::MemoryStore::default();
        assert!(read_staging_order(&store, authority, candidate).await.unwrap().is_none());
        let key = rtdb_s3::StagingUploads::archive_key(authority, candidate).unwrap();
        let archive = encode_staged_source(&order, Bytes::from_static(b"encrypted backup")).unwrap();
        store.put(&key, archive).await.unwrap();
        assert!(read_saved_order(&store, authority, candidate).await.unwrap().is_none());
        assert_eq!(read_staging_order(&store, authority, candidate).await.unwrap(), Some(order));
        let malformed = rtdb_storage::MemoryStore::default();
        malformed.put(&key, Bytes::from_static(b"\xff\xff\xff\xffinvalid header")).await.unwrap();
        assert!(read_staging_order(&malformed, authority, candidate).await.is_err());
    }
}

#[cfg(all(test, unix))]
mod tests;
