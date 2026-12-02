use std::{ops::AsyncFnOnce, sync::Arc};

use futures::{StreamExt, TryStreamExt, stream};
use rtdb_crypt::{Context, Generation, Kms, RecoveryKeyHold};
use rtdb_format::journal::{Checkpoint, Manifest, ObjectId, Record, RecoveryBase};
use rtdb_index::branches::BranchCut;
use rtdb_lineage::{ApplicationStream, SignedApplicationCut, SignedInstallationAnchor};
use rtdb_stream_journal::{AuthenticatedCut, HistoryArchive, Lsn};
use rtdb_store::{ObjectKey, ObjectStore, ObjectVersionHold, read_file_bounded, read_fresh_manifest, read_versioned_file, read_versioned_manifest};
use rtdb_tx::transact::{Receipt, TransactState};
use rtdb_types::{Anomaly, AnomalyCategory, PhysicalObjectVersion, Result, Timestamp, rtdb_v1::Basis};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{journal::{Stream, journal_error}, replay::{BackupAuthentication, BackupSource, Committed, JournalCoordinates, RestoreOrigin}};

use super::{Lease, MultiDatabase, next, no_writer};

const HISTORY_BACKUP_HEADER: &[u8; 8] = b"RTDBHST\x00";
const HISTORY_BACKUP_FILES_HEADER: &[u8; 8] = b"RTDBHST\x01";
const HISTORY_BACKUP_TAIL_HEADER: &[u8; 8] = b"RTDBHST\x02";
const HISTORY_BACKUP_PAGE_KEYS_HEADER: &[u8; 8] = b"RTDBHST\x03";
const HISTORY_BACKUP_FILES_AND_PAGE_KEYS_HEADER: &[u8; 8] = b"RTDBHST\x04";
const HEADER_BYTES: usize = HISTORY_BACKUP_HEADER.len() + Basis::WIDTH + 8 + 8;
const PREPARED_ATTACHMENT_READS: usize = 16;

mod custody;
pub use custody::PreparedAttachmentReadback;
mod files;
mod prestage;
mod page_capture;
use page_capture::ArchivedPageKeys;
pub use page_capture::PageKeyReclamation;
mod prepared_replay;
pub use prepared_replay::{PreparedCheckpointCache, PreparedCheckpointOffer, PreparedDelta, PreparedRecoveryBackup, PreparedReplaySource};
pub(crate) use prepared_replay::PreparedRestore;
use prepared_replay::PreparedSourcePages;
pub use prestage::{PreparedAttachments, PreparedBackupFiles};
pub use files::BackupFileRelocation;
use files::{ArchivedFiles, RelocationIndex};
mod salvage;
pub use salvage::{RecoveryBackup, SalvageEvidence, SalvageSource, SalvagedBackup};
#[cfg(test)]
pub(super) use salvage::replay_test_retained;

pub struct PortableBackup(Vec<u8>);

/// The restored checkpoint a custody hold keeps: its position, the position it
/// covers through, and the digest of its exact record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckpointRef {
    pub at: Lsn,
    pub through: Lsn,
    pub record_sha256: [u8; 32],
}

/// The custody `Hold` an installer wrote for the recovery operation and the
/// checkpoint it keeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HoldRef {
    pub id: Uuid,
    pub checkpoint: CheckpointRef,
}

impl HoldRef {
    /// Whether a newer base has replaced the held checkpoint on a journal whose
    /// retained floor is `floor`. The trim rule (T2) lets no trim reach a held
    /// position, so a floor above the held checkpoint means the hold was
    /// released first, and the `Unhold` need not itself still be retained.
    pub fn released(&self, floor: Lsn) -> bool {
        floor > self.checkpoint.at
    }
}

struct BackupHeader<'a> {
    cut: BranchCut,
    through_lsn: Lsn,
    format: BackupFormat,
    proof: &'a [u8],
    context: &'a [u8],
    ciphertext: &'a [u8],
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BackupFormat {
    Checkpoint { files: bool, page_keys: bool },
    PreparedTail,
}

impl BackupFormat {
    fn marker(self) -> &'static [u8; 8] {
        match self {
            Self::Checkpoint { files: false, page_keys: false } => HISTORY_BACKUP_HEADER,
            Self::Checkpoint { files: true, page_keys: false } => HISTORY_BACKUP_FILES_HEADER,
            Self::Checkpoint { files: false, page_keys: true } => HISTORY_BACKUP_PAGE_KEYS_HEADER,
            Self::Checkpoint { files: true, page_keys: true } => HISTORY_BACKUP_FILES_AND_PAGE_KEYS_HEADER,
            Self::PreparedTail => HISTORY_BACKUP_TAIL_HEADER,
        }
    }
}

impl<'a> BackupHeader<'a> {
    fn parse(bytes: &'a [u8]) -> Result<Self> {
        if bytes.len() > PortableBackup::MAX_BYTES { return Err(backup_too_large()); }
        let (header, body) = bytes.split_first_chunk::<HEADER_BYTES>().ok_or_else(invalid_backup)?;
        let format = match &header[..HISTORY_BACKUP_HEADER.len()] {
            marker if marker == HISTORY_BACKUP_HEADER => BackupFormat::Checkpoint { files: false, page_keys: false },
            marker if marker == HISTORY_BACKUP_FILES_HEADER => BackupFormat::Checkpoint { files: true, page_keys: false },
            marker if marker == HISTORY_BACKUP_PAGE_KEYS_HEADER => BackupFormat::Checkpoint { files: false, page_keys: true },
            marker if marker == HISTORY_BACKUP_FILES_AND_PAGE_KEYS_HEADER => BackupFormat::Checkpoint { files: true, page_keys: true },
            marker if marker == HISTORY_BACKUP_TAIL_HEADER => BackupFormat::PreparedTail,
            _ => return Err(invalid_backup()),
        };
        let coordinates = &header[HISTORY_BACKUP_HEADER.len()..];
        let (basis, coordinates) = coordinates.split_first_chunk::<{ Basis::WIDTH }>().unwrap();
        let (time, lsn) = coordinates.split_first_chunk::<8>().unwrap();
        let basis = Basis::from_bytes(basis)?;
        let through_lsn = Lsn(u64::from_be_bytes(lsn.try_into().unwrap()));
        if basis.incarnation() == [0; 16] || through_lsn.0 == 0 { return Err(invalid_backup()); }
        let (length, body) = body.split_first_chunk::<4>().ok_or_else(invalid_backup)?;
        let (proof, ciphertext) = body.split_at_checked(u32::from_be_bytes(*length) as usize).ok_or_else(invalid_backup)?;
        Ok(Self {
            cut: BranchCut { basis, system_time: Timestamp(i64::from_be_bytes(*time)) },
            through_lsn, format, proof, context: &bytes[..bytes.len() - ciphertext.len()], ciphertext,
        })
    }

    fn history_archive(&self, application: ApplicationStream<'_>) -> Result<HistoryArchive> {
        if self.format == BackupFormat::PreparedTail { return Err(invalid_backup()); }
        let mut proof = self.proof;
        let archive = HistoryArchive::read_from(&mut proof).map_err(|_| invalid_backup())?;
        let cut = archive.cut();
        if !proof.is_empty()
            || cut.stream() != application.stream
            || cut.end() != self.through_lsn
            || archive.verify(application.anchor).is_err()
        {
            return Err(invalid_backup());
        }
        Ok(archive)
    }

    async fn open_plaintext(&self, kms: &dyn Kms) -> Result<rtdb_crypt::Plaintext> {
        let incarnation = Uuid::from_bytes(self.cut.basis.incarnation());
        rtdb_crypt::open(kms, incarnation, backup_context(self.context), self.ciphertext).await
    }

    async fn open(&self, kms: &dyn Kms) -> Result<(TransactState, Option<ArchivedFiles>, Generation, Option<ArchivedPageKeys>)> {
        let BackupFormat::Checkpoint { files, page_keys } = self.format else { return Err(invalid_backup()); };
        let mut plaintext = self.open_plaintext(kms).await?;
        let generation = plaintext.generation;
        let capture = if page_keys {
            let (capture, start) = ArchivedPageKeys::split(&plaintext.bytes, generation, self.cut.basis.position())?;
            plaintext.bytes.drain(..start);
            Some(capture)
        } else {
            None
        };
        let (transactions, archived_files) = if files {
            let (transactions, files) = ArchivedFiles::decode(plaintext, self.cut)?;
            (transactions, Some(files))
        } else {
            (TransactState::decode_binary_checkpoint(&plaintext.bytes, self.cut)?, None)
        };
        Ok((transactions, archived_files, generation, capture))
    }
}

pub(super) fn signed_cut(cut: &AuthenticatedCut) -> SignedApplicationCut {
    SignedApplicationCut {
        journal: cut.journal().0,
        stream: cut.stream(),
        through: cut.end(),
        root: cut.root(),
    }
}

impl PortableBackup {
    pub const MAX_BYTES: usize = 256 << 20;

    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }

    /// Opens a portable history proof using the caller's application binding.
    pub fn history_archive(bytes: &[u8], application: ApplicationStream<'_>) -> Result<HistoryArchive> {
        BackupHeader::parse(bytes)?.history_archive(application)
    }

    /// Verifies a writer-driven backup against the independently configured source binding.
    pub async fn verify_history(bytes: &[u8], source: &SalvageSource<'_>) -> Result<RecoveryBackup> {
        let application = ApplicationStream { stream: source.stream, anchor: source.journal.anchor() };
        Self::verify_history_for(bytes, source.database, application, source.kms.clone()).await
    }

    /// Reopens an exact backup without consulting the live source journal or object store.
    pub async fn verify_history_for(
        bytes: &[u8], database: Uuid, application: ApplicationStream<'_>, kms: Arc<dyn Kms>,
    ) -> Result<RecoveryBackup> {
        require_durable_custody(kms.as_ref())?;
        let header = BackupHeader::parse(bytes)?;
        if header.cut.basis.incarnation() != *database.as_bytes() {
            return Err(invalid_backup());
        }
        let archive = header.history_archive(application)?;
        let cut = archive.cut();
        let backup = Self::open_at_cut(bytes, header, &cut, kms).await?;
        Ok(RecoveryBackup::portable(backup, cut, Arc::new(archive)))
    }

    async fn open_at_cut(
        bytes: &[u8], header: BackupHeader<'_>, cut: &AuthenticatedCut, kms: Arc<dyn Kms>,
    ) -> Result<VerifiedBackup> {
        let (transactions, files, generation, page_keys) = header.open(kms.as_ref()).await?;
        let restore = BackupSource {
            cut: header.cut, through_lsn: header.through_lsn,
            authentication: BackupAuthentication { signed_source: signed_cut(cut), signed_installation: None, page_custody: None, page_keys_unreadable_by: None },
        };
        let mut verified = VerifiedBackup::assemble(restore, Sha256::digest(bytes).into(), transactions, files, kms, generation).await?;
        verified.portable_page_keys = page_keys;
        Ok(verified)
    }

    fn header_len(proof: &[u8]) -> usize {
        HEADER_BYTES + 4 + proof.len()
    }

    async fn seal(
        kms: &dyn Kms, generation: Generation, cut: BranchCut, through_lsn: Lsn,
        proof: &[u8], format: BackupFormat, body: &[u8],
    ) -> Result<Self> {
        let header_len = Self::header_len(proof);
        let body_limit = Self::MAX_BYTES.checked_sub(header_len).ok_or_else(backup_too_large)?;
        if body.len() > body_limit {
            return Err(backup_too_large());
        }
        let mut header = Vec::with_capacity(header_len);
        header.extend_from_slice(format.marker());
        header.extend_from_slice(&cut.basis.to_bytes());
        header.extend_from_slice(&cut.system_time.0.to_be_bytes());
        header.extend_from_slice(&through_lsn.0.to_be_bytes());
        let length = u32::try_from(proof.len()).map_err(|_| backup_too_large())?;
        header.extend_from_slice(&length.to_be_bytes());
        header.extend_from_slice(proof);
        let ciphertext = rtdb_crypt::seal(kms, generation, backup_context(&header), body).await?;
        if ciphertext.len() > body_limit {
            return Err(backup_too_large());
        }
        kms.check_readable(generation).await?;
        header.extend_from_slice(&ciphertext);
        Ok(Self(header))
    }
}

pub struct VerifiedBackup {
    source: BackupSource,
    manifest_sha256: [u8; 32],
    transactions: TransactState,
    files: Option<ArchivedFiles>,
    custody_keys: Arc<dyn Kms>,
    custody_generation: Generation,
    prepared_restore: Option<PreparedRestore>,
    prepared_pages: Option<PreparedSourcePages>,
    prepared_attachments: Option<PreparedAttachments>,
    portable_page_keys: Option<ArchivedPageKeys>,
}

impl VerifiedBackup {
    pub fn bind_page_custody(&mut self, commitment: [u8; 32], unreadable_by: Option<i64>) {
        self.source.authentication.page_custody = Some(commitment);
        self.source.authentication.page_keys_unreadable_by = unreadable_by;
    }

    /// Validated replay state whose encrypted inputs remain readable under custody.
    async fn assemble(
        source: BackupSource, manifest_sha256: [u8; 32], transactions: TransactState, files: Option<ArchivedFiles>,
        custody_keys: Arc<dyn Kms>, custody_generation: Generation,
    ) -> Result<Self> {
        transactions.require_authenticated_portable_checkpoint()?;
        custody_keys.check_readable(custody_generation).await?;
        Ok(Self { source, manifest_sha256, transactions, files, custody_keys, custody_generation,
            prepared_restore: None, prepared_pages: None, prepared_attachments: None, portable_page_keys: None })
    }

    async fn package_checkpoint(&self, proof: &[u8]) -> Result<PortableBackup> {
        if self.prepared_restore.is_some() { return Err(invalid_backup()); }
        let checkpoint;
        let body = match &self.files {
            Some(files) => files.as_bytes(),
            None => {
                checkpoint = self.transactions.encode_authenticated_portable_checkpoint()?;
                &checkpoint
            }
        };
        self.package_body(proof, body, self.files.is_some()).await
    }

    async fn package_body(&self, proof: &[u8], body: &[u8], files: bool) -> Result<PortableBackup> {
        let framed;
        let body = if let Some(keys) = &self.portable_page_keys {
            framed = keys.frame(body, PortableBackup::MAX_BYTES.saturating_sub(PortableBackup::header_len(proof)))?;
            framed.as_ref()
        } else {
            body
        };
        PortableBackup::seal(
            self.custody_keys.as_ref(), self.custody_generation, self.source.cut, self.source.through_lsn,
            proof, BackupFormat::Checkpoint { files, page_keys: self.portable_page_keys.is_some() }, body,
        ).await
    }

    pub fn signed_source_cut(&self) -> SignedApplicationCut {
        self.source.authentication.signed_source
    }

    pub fn lineage_proof_bytes<'a>(&self, bytes: &'a [u8]) -> Result<&'a [u8]> {
        if <[u8; 32]>::from(Sha256::digest(bytes)) != self.manifest_sha256 {
            return Err(invalid_backup());
        }
        Ok(BackupHeader::parse(bytes)?.proof)
    }

    pub fn source_basis(&self) -> Basis {
        self.source.cut.basis
    }

    pub fn source_lsn(&self) -> Lsn {
        self.source.through_lsn
    }

    pub fn source_system_time(&self) -> Timestamp {
        self.source.cut.system_time
    }

    pub fn manifest_sha256(&self) -> [u8; 32] {
        self.manifest_sha256
    }

    pub async fn source_receipt(&self, key: &[u8]) -> Result<Receipt> {
        self.custody_keys.check_readable(self.custody_generation).await?;
        let result = self.transactions.tx_status(key);
        if let Some(pages) = &self.prepared_pages
            && result.as_ref().is_err_and(|error| error.code == "rtdb/unknown-transaction")
        {
            return pages.receipt(&self.transactions, key).await;
        }
        result
    }

    #[cfg(test)]
    pub(in crate::multi) fn source_index(&self) -> &rtdb_index::branches::BranchIndex {
        self.transactions.index()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InstalledBackup {
    source: BackupSource,
    destination_basis: Basis,
    manifest_sha256: [u8; 32],
    activation_scope: Option<crate::ActivationScope>,
}

pub struct BackupObjectReadback {
    pub installation: InstalledBackup,
    pub journal_head: Lsn,
    /// The custody hold the installer wrote, when the journal holds one.
    pub hold: Option<HoldRef>,
    pub checkpoint: ObjectId,
    pub generation: Generation,
    pub versions: Vec<PhysicalObjectVersion>,
}

impl InstalledBackup {
    pub fn page_custody(&self) -> Option<[u8; 32]> {
        self.source.authentication.page_custody
    }

    pub fn page_keys_unreadable_by(&self) -> Option<i64> {
        self.source.authentication.page_keys_unreadable_by
    }

    pub fn signed_source_cut(&self) -> SignedApplicationCut {
        self.source.authentication.signed_source
    }

    pub fn signed_installation_anchor(&self) -> Option<SignedInstallationAnchor> {
        self.source.authentication.signed_installation
    }

    pub fn source_incarnation(&self) -> Uuid {
        Uuid::from_bytes(self.source_basis().incarnation())
    }

    pub fn source_basis(&self) -> Basis {
        self.source.cut.basis
    }

    pub fn source_lsn(&self) -> Lsn {
        self.source.through_lsn
    }

    pub fn source_system_time(&self) -> Timestamp {
        self.source.cut.system_time
    }

    pub fn destination_basis(&self) -> Basis {
        self.destination_basis
    }

    pub fn manifest_sha256(&self) -> [u8; 32] {
        self.manifest_sha256
    }

    pub fn activation_scope(&self) -> Option<crate::ActivationScope> {
        self.activation_scope
    }
}

impl MultiDatabase {
    pub async fn portable_backup(&mut self) -> Result<PortableBackup> {
        Box::pin(async move {
            require_durable_custody(self.stream.kms.as_ref())?;
            self.refresh_with_projection(false).await?;
            self.require_active()?;
            self.require_destroyed_generation()?;
            let state = self.state();
            let through_lsn = state.head;
            if through_lsn.0 == 0 {
                return Err(invalid_backup());
            }
            let generation = Generation { database: self.options.database, number: state.generation };
            if state.records.iter().any(|record| matches!(record, Record::Tx { objects, .. } if !objects.is_empty())) {
                return Err(backup_dependencies());
            }
            let closure = state.closure_inputs().without_ranked_catalogues()
                .resolve(&self.stream, self.store.as_ref(), state.epoch).await?;
            if closure.pins().next().is_some() || closure.contains_pinned_files() {
                return Err(backup_dependencies());
            }
            let journal = self.stream.history.as_ref().ok_or_else(invalid_backup)?;
            let stream = self.journal_stream();
            let archive = journal.archive(stream, through_lsn).await.map_err(|error| match error {
                rtdb_stream_journal::JournalError::Unavailable => Anomaly::new(
                    AnomalyCategory::Unavailable, "rtdb/backup-cut-unavailable",
                    "The exact backup head has no readable certificate",
                ),
                error => journal_error(error),
            })?;
            let source = archive.cut();
            if source.stream() != stream || source.end() != through_lsn || archive.verify(journal.anchor()).is_err() {
                return Err(invalid_backup());
            }
            let mut proof = Vec::new();
            archive.write_to(&mut proof).map_err(|_| invalid_backup())?;
            let cut = state.transactions.index().head();
            let checkpoint = state.transactions.encode_authenticated_portable_checkpoint()?;
            let header_len = PortableBackup::header_len(&proof);
            let body_limit = PortableBackup::MAX_BYTES.checked_sub(header_len).ok_or_else(backup_too_large)?;
            let prior_index = if let Some((index, relocations)) = read_relocation_index(
                &self.stream, self.store.as_ref(), state.coordinates.origin,
            ).await? {
                if relocation_ids(index, &relocations).any(|id| !closure.contains(id)) {
                    return Err(invalid_backup());
                }
                Some(index)
            } else {
                None
            };
            let source_files: Vec<_> = closure.files().filter(|id| Some(*id) != prior_index).collect();
            let with_files = !source_files.is_empty();
            let body = if with_files {
                let mut body = files::archive_prefix(&checkpoint, source_files.len())?;
                for id in source_files {
                    let remaining = body_limit.checked_sub(body.len()).ok_or_else(backup_too_large)?;
                    let file = read_file_bounded(self.store.as_ref(), self.stream.kms.as_ref(), id, remaining).await?;
                    if file.generation != generation {
                        return Err(backup_dependencies());
                    }
                    files::append_archive_file(&mut body, id, files::Attachment::Inline(&file.bytes))?;
                }
                bytes::Bytes::from(body)
            } else {
                checkpoint
            };
            let capture = self.archive_page_keys(generation, cut.basis.position()).await?;
            let framed = match &capture {
                Some(capture) => capture.frame(&body, body_limit)?,
                None => body,
            };
            PortableBackup::seal(self.stream.kms.as_ref(), generation, cut, through_lsn, &proof,
                BackupFormat::Checkpoint { files: with_files, page_keys: capture.is_some() }, &framed).await
        }).await
    }

    pub async fn install_portable_backup(&mut self, backup: VerifiedBackup) -> Result<InstalledBackup> {
        self.install_portable_backup_with_custody(backup, None, None).await
    }

    /// Commits journal custody for `operation` when the destination key is held elsewhere.
    pub async fn install_portable_backup_holding_journal(
        &mut self, backup: VerifiedBackup, operation: Uuid,
    ) -> Result<InstalledBackup> {
        self.install_portable_backup_with_custody(backup, None, Some(operation)).await
    }

    /// Retains the destination key generation before committing the restore and its journal hold.
    /// A fresh install requires the destination writer lease.
    /// A retry verifies the original active hold and completes any outstanding trim.
    pub async fn install_portable_backup_holding_key(
        &mut self, backup: VerifiedBackup, hold: RecoveryKeyHold,
    ) -> Result<InstalledBackup> {
        self.install_portable_backup_with_custody(backup, Some(hold), Some(hold.operation)).await
    }

    async fn install_portable_backup_with_custody(
        &mut self, backup: VerifiedBackup, hold: Option<RecoveryKeyHold>, operation: Option<Uuid>,
    ) -> Result<InstalledBackup> {
        Box::pin(async move {
            let VerifiedBackup { mut source, manifest_sha256, mut transactions, files, custody_keys, custody_generation,
                prepared_restore, prepared_attachments, .. } = backup;
            if source.cut.basis.incarnation() == self.incarnation() {
                return Err(Anomaly::incorrect("rtdb/restore-same-deployment", "Restore needs a fresh deployment identity"));
            }
            self.refresh_with_projection(false).await?;
            self.require_active()?;
            if let Some(installed) = self.applied_backup()? {
                if installed.manifest_sha256 == manifest_sha256 && installed.source.cut == source.cut
                    && installed.source.through_lsn == source.through_lsn
                    && installed.signed_source_cut() == source.authentication.signed_source
                    && installed.page_custody() == source.authentication.page_custody
                    && installed.page_keys_unreadable_by().is_none_or(|deadline| Some(deadline) == source.authentication.page_keys_unreadable_by)
                {
                    self.verify_installed_files().await?;
                    if let Some(hold) = hold {
                        self.check_backup_key_hold(hold, self.staged_backup_checkpoint()?.key_generation)?;
                        self.stream.kms.require_recovery_key(hold).await?;
                    }
                    if let Some(operation) = operation {
                        self.finish_installed_backup(operation).await?;
                    }
                    return Ok(installed);
                }
                return Err(nonempty());
            }
            let journal = self.stream.history.as_ref().ok_or_else(invalid_backup)?.anchor().journal().0;
            let stream = self.journal_stream();
            let signed_source = source.authentication.signed_source;
            if signed_source.journal == journal && signed_source.stream == stream {
                return Err(invalid_backup());
            }
            let lease = self.authority()?;
            self.require_destroyed_generation()?;
            let state = self.state();
            if state.coordinates.origin.is_some() || state.transactions.index().head().basis.position() != 0
                || state.records.iter().any(|record| !record.permits_fresh_restore())
            {
                return Err(nonempty());
            }
            let writer = self.writer.as_ref().ok_or_else(no_writer)?;
            if writer.pipeline.next_position() != next(state.head)?.0 {
                return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/restore-pending-writes", "The writer is settling an admitted transaction"));
            }
            custody_keys.check_readable(custody_generation).await?;
            transactions.restore_in(self.incarnation())?;
            if let Some(hold) = hold {
                self.check_backup_key_hold(hold, state.generation)?;
                self.stream.kms.retain_recovery_key(hold).await?;
            }
            let generation = Generation { database: self.options.database, number: state.generation };
            let relocations = match (files, prepared_attachments) {
                (None, Some(attachments)) if hold.is_some() && custody_generation == generation => attachments.relocations(generation)?,
                (Some(files), None) => {
                    let mut index = RelocationIndex::default();
                    for (source_file, attachment) in files.entries() {
                        custody_keys.check_readable(custody_generation).await?;
                        let destination_file = match attachment {
                            files::Attachment::Inline(bytes) => self.write_file(bytes).await?,
                            files::Attachment::Prepared(receipt) if hold.is_some() => {
                                let prepared = PreparedBackupFiles {
                                    store: &self.store, keys: self.stream.kms.clone(), generation, checkpoints: None,
                                };
                                let (destination, version) = prepared.destination(source_file, receipt).await?;
                                index.prepared_versions.insert(destination, files::version_digest(&version));
                                destination
                            }
                            files::Attachment::Prepared(_) => return Err(invalid_backup()),
                        };
                        index.relocations.push(BackupFileRelocation { source_file, destination_file });
                    }
                    index
                }
                (None, None) => RelocationIndex::default(),
                _ => return Err(invalid_backup()),
            };
            let (portable_file_index, destination_files) = if relocations.relocations.is_empty() {
                (None, Vec::new())
            } else {
                custody_keys.check_readable(custody_generation).await?;
                let index_id = self.write_file(&files::encode_relocations(&relocations)?).await?;
                (Some(index_id), relocation_ids(index_id, &relocations.relocations).collect())
            };
            source.authentication.signed_installation = Some(SignedInstallationAnchor {
                journal,
                stream,
                position: next(self.state().head)?,
            });
            let origin = RestoreOrigin {
                digest: manifest_sha256,
                through: source.cut.basis.position(),
                source: None,
                backup: Some(source),
                portable_file_index,
            };
            let cut = self.install_restored_state(lease, transactions, prepared_restore, origin, destination_files, operation, async || {
                custody_keys.check_readable(custody_generation).await
            }).await?;
            Ok(InstalledBackup {
                source,
                destination_basis: cut.basis,
                manifest_sha256,
                activation_scope: self.stream.activation_scope,
            })
        }).await
    }

    async fn finish_installed_backup(&mut self, operation: Uuid) -> Result<()> {
        let (at, checkpoint) = self.staged_backup_records()?;
        if checkpoint.recovery_operation != Some(operation) || !self.state().holds.contains(*operation.as_bytes()) {
            return Err(invalid_backup());
        }
        if self.state().journal_floor == at
            || self.stream.staging_prepared_restore && self.stream.activation_scope.is_some()
        {
            return Ok(());
        }
        let through = Lsn(checkpoint.through);
        if let Ok(lease) = self.authority() {
            return self.trim_committed_checkpoint(lease, at, through).await;
        }
        let hold = self.installed_hold().await?.filter(|hold| hold.id == operation).ok_or_else(invalid_backup)?;
        let state = self.state();
        self.finish_backup_installer(hold, state.journal_floor, state.head, state.lease).await
    }

    /// Proves the checkpoint that committed the recovery custody hold.
    pub async fn installed_hold(&mut self) -> Result<Option<HoldRef>> {
        self.refresh_with_projection(false).await?;
        self.require_active()?;
        let state = self.state();
        let Some(at) = self.applied_backup()?.and_then(|installed| installed.signed_installation_anchor()).map(|anchor| anchor.position)
        else { return Ok(None); };
        if at < state.floor { return Ok(None); }
        let base = state.checkpoint_at(at)?;
        let Some(operation) = base.checkpoint.recovery_operation else { return Ok(None); };
        let page = self.stream.read_checkpoint_record(at).await.map_err(journal_error)?;
        let [(position, bytes)] = page.records.as_slice() else { return Err(invalid_backup()); };
        if *position != at || page.floor != state.journal_floor || page.head < state.head {
            return Err(invalid_backup());
        }
        let announced = self.stream.decode_unproven(at, bytes).await?;
        if announced.record != Record::Checkpoint(base.checkpoint.clone()) { return Err(invalid_backup()); }
        let journal = self.stream.history.as_ref().ok_or_else(invalid_backup)?;
        let inclusion = journal.inclusion(self.stream.id, at, state.head).await.map_err(journal_error)?;
        let leaf = inclusion.verify(journal.anchor()).map_err(|_| invalid_backup())?;
        let digest: [u8; 32] = Sha256::digest(bytes).into();
        if leaf.at != at || leaf.stream != self.stream.id || leaf.writer_epoch != announced.epoch || leaf.payload_sha256 != digest {
            return Err(invalid_backup());
        }
        Ok(Some(HoldRef { id: operation, checkpoint: CheckpointRef { at, through: Lsn(base.checkpoint.through), record_sha256: digest } }))
    }

    /// Whether custody is over: the journal's `Unhold` released the hold and a
    /// newer base moved the floor above the held checkpoint. Anyone with the
    /// journal's keys verifies it by reading.
    pub async fn hold_released(&mut self, hold: &HoldRef) -> Result<bool> {
        self.refresh_with_projection(false).await?;
        Ok(!self.state().holds.contains(*hold.id.as_bytes()) && hold.released(self.state().floor))
    }

    fn check_backup_key_hold(&self, hold: RecoveryKeyHold, generation: u64) -> Result<()> {
        if self.stream.activation_scope.is_none()
            || hold.generation != (Generation { database: self.options.database, number: generation })
        {
            return Err(invalid_backup());
        }
        Ok(())
    }

    pub async fn installed_backup(&mut self) -> Result<Option<InstalledBackup>> {
        self.refresh_with_projection(false).await?;
        self.require_active()?;
        self.verify_installed_files().await?;
        self.applied_backup()
    }

    pub async fn installed_backup_file_relocations(&mut self) -> Result<Vec<BackupFileRelocation>> {
        self.refresh_with_projection(false).await?;
        self.require_active()?;
        self.verify_installed_files().await
    }

    /// Checks provider holds for the commissioned, staged backup's exact object closure.
    pub async fn check_installed_backup_object_holds(
        &mut self, archive_sha256: [u8; 32], holds: &dyn ObjectVersionHold,
    ) -> Result<BackupObjectReadback> {
        self.read_installed_backup_objects(archive_sha256, Some(holds)).await
    }

    /// Authenticates the staged backup's object closure and observes the exact versions read.
    pub async fn observe_installed_backup_object_versions(&mut self, archive_sha256: [u8; 32]) -> Result<BackupObjectReadback> {
        self.read_installed_backup_objects(archive_sha256, None).await
    }

    async fn read_installed_backup_objects(
        &mut self, archive_sha256: [u8; 32], holds: Option<&dyn ObjectVersionHold>,
    ) -> Result<BackupObjectReadback> {
        self.refresh_with_projection(false).await?;
        self.require_active()?;
        let installed = self.applied_backup()?.filter(|installed| {
            installed.activation_scope().is_some() && installed.manifest_sha256() == archive_sha256
        }).ok_or_else(invalid_backup)?;
        let state = self.state();
        let head = state.head;
        let checkpoint = self.staged_backup_checkpoint()?.clone();
        let store = self.store.as_ref();
        let kms = self.stream.kms.as_ref();
        let (manifest, checkpoint_version) = read_versioned_manifest(store, kms, checkpoint.manifest, holds).await?;
        if manifest.generation.number != checkpoint.key_generation || !manifest.contents().pins.is_empty() {
            return Err(invalid_backup());
        }
        let index_id = state.coordinates.origin.and_then(|origin| origin.portable_file_index);
        let versions = self.read_backup_object_versions(
            installed, manifest.contents(), manifest.generation, checkpoint_version, index_id, holds, None,
        ).await?;
        let hold = self.installed_hold().await?;
        self.refresh_with_projection(false).await?;
        if self.state().head != head || self.staged_backup_checkpoint()? != &checkpoint {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/backup-installation-changed",
                "The staged backup changed during the object hold readback"));
        }
        Ok(BackupObjectReadback {
            installation: installed, journal_head: head, hold, checkpoint: checkpoint.manifest,
            generation: manifest.generation, versions,
        })
    }

    async fn read_backup_object_versions(
        &self, installed: InstalledBackup, manifest: &Manifest, generation: Generation,
        checkpoint_version: PhysicalObjectVersion, index_id: Option<ObjectId>,
        holds: Option<&dyn ObjectVersionHold>, attachment_readback: Option<PreparedAttachmentReadback<'_>>,
    ) -> Result<Vec<PhysicalObjectVersion>> {
        let store = self.store.as_ref();
        let kms = self.stream.kms.as_ref();
        let members = &manifest.files;
        if members.iter().any(|file| file.database != self.options.database) {
            return Err(invalid_backup());
        }
        let mut versions = Vec::with_capacity(members.len() + 2);
        versions.push(checkpoint_version);
        if let Some(base) = &manifest.recovery_base {
            let prepared = PreparedRestore::decode(&base.replay, base.object, generation)?;
            versions.push(prepared.observe_version(base.object, store, holds).await?);
        }
        let index = if let Some(index_id) = index_id {
            if !members.contains(&index_id) {
                return Err(invalid_backup());
            }
            let (index, version) = read_versioned_file(store, kms, index_id, files::MAX_INDEX_BYTES, holds).await?;
            let index = files::decode_relocations(&index.bytes, installed.source_incarnation(), index_id)?;
            if index.relocations.iter().any(|relocation| !members.contains(&relocation.destination_file)) {
                return Err(invalid_backup());
            }
            versions.push(version);
            index
        } else {
            RelocationIndex::default()
        };
        let attachments = members.iter().copied().filter(|file| Some(*file) != index_id);
        if let Some(readback) = attachment_readback {
            if let PreparedAttachmentReadback::Confirm(observed) = readback
                && observed.len() != members.len() - usize::from(index_id.is_some())
            {
                return Err(invalid_backup());
            }
            let checked = stream::iter(attachments).map(|file| {
                let expected = index.prepared_versions.get(&file);
                async move {
                    let expected = expected.ok_or_else(invalid_backup)?;
                    let key = ObjectKey::new(file.to_string())?;
                    let version = match (readback, holds) {
                        (PreparedAttachmentReadback::ServingNames, Some(holds)) => {
                            let (size, version) = holds.observe_held_current(&key).await?;
                            check_attachment_size(size)?;
                            version
                        }
                        (PreparedAttachmentReadback::Confirm(observed), Some(holds)) => {
                            let version = observed.get(&file).ok_or_else(invalid_backup)?;
                            holds.require_held(&key, version).await?;
                            version.clone()
                        }
                        (PreparedAttachmentReadback::Observe, holds) => {
                            let observed = store.observe_head(&key).await?;
                            check_attachment_size(observed.value.size)?;
                            let version = observed.version.ok_or_else(invalid_backup)?;
                            if let Some(holds) = holds { holds.require_held(&key, &version).await?; }
                            version
                        }
                        _ => return Err(invalid_backup()),
                    };
                    check_attachment_version(expected, &version)?;
                    Ok::<_, Anomaly>(version)
                }
            }).buffered(PREPARED_ATTACHMENT_READS).try_collect::<Vec<_>>().await?;
            versions.extend(checked);
        } else {
            for file in attachments {
                let (_, version) = read_versioned_file(store, kms, file, PortableBackup::MAX_BYTES, holds).await?;
                if let Some(expected) = index.prepared_versions.get(&file) { check_attachment_version(expected, &version)?; }
                versions.push(version);
            }
        }
        versions.push(self.token_keys.read_object_version(generation.number, kms, holds).await?);
        Ok(versions)
    }

    async fn verify_installed_files(&self) -> Result<Vec<BackupFileRelocation>> {
        let state = self.state();
        if !state.coordinates.origin.is_some_and(|origin| origin.backup.is_some()) {
            return Ok(Vec::new());
        }
        let checkpoint = self.installed_backup_checkpoint()?;
        let manifest = read_fresh_manifest(self.store.as_ref(), self.stream.kms.as_ref(), checkpoint.manifest).await?;
        if manifest.generation.number != checkpoint.key_generation {
            return Err(invalid_backup());
        }
        let Some((index_id, relocations)) = read_relocation_index(
            &self.stream, self.store.as_ref(), state.coordinates.origin,
        ).await? else {
            return Ok(Vec::new());
        };
        if relocation_ids(index_id, &relocations).any(|id| !manifest.contents().files.contains(&id)) {
            return Err(invalid_backup());
        }
        for relocation in &relocations {
            read_file_bounded(
                self.store.as_ref(), self.stream.kms.as_ref(), relocation.destination_file, PortableBackup::MAX_BYTES,
            ).await?;
        }
        Ok(relocations)
    }

    fn installed_backup_checkpoint(&self) -> Result<&Checkpoint> {
        let state = self.state();
        state.base.as_ref().map(|base| &base.checkpoint)
            .or_else(|| state.records.iter().find_map(|record| match record {
                Record::Checkpoint(checkpoint) if checkpoint.restore => Some(checkpoint),
                _ => None,
            }))
            .ok_or_else(invalid_backup)
    }

    fn staged_backup_checkpoint(&self) -> Result<&Checkpoint> {
        self.staged_backup_records().map(|(_, checkpoint)| checkpoint)
    }

    pub(super) fn has_staged_custody_hold(&self) -> bool {
        self.stream.staging_prepared_restore && self.staged_backup_records().is_ok()
    }

    fn staged_backup_records(&self) -> Result<(Lsn, &Checkpoint)> {
        let state = self.state();
        let anchor = state.coordinates.origin.and_then(|origin| origin.backup)
            .and_then(|source| source.authentication.signed_installation).ok_or_else(invalid_backup)?;
        let at = anchor.position;
        let index = at.0.checked_sub(state.floor.0).and_then(|offset| usize::try_from(offset).ok())
            .ok_or_else(backup_dependencies)?;
        let (before, restore) = state.records.split_at_checked(index).ok_or_else(invalid_backup)?;
        let [Record::Checkpoint(checkpoint), after @ ..] = restore else { return Err(invalid_backup()); };
        if !checkpoint.restore || checkpoint.recovery_operation.is_none()
            || !before.iter().all(Record::permits_fresh_restore) || !after.iter().all(recovery_lease_record)
        {
            return Err(backup_dependencies());
        }
        Ok((at, checkpoint))
    }

    fn applied_backup(&self) -> Result<Option<InstalledBackup>> {
        let state = self.state();
        let Some((origin, source)) = state.coordinates.origin.and_then(|origin| origin.backup.map(|source| (origin, source))) else {
            return Ok(None);
        };
        Ok(Some(InstalledBackup {
            source,
            destination_basis: Basis::new(self.incarnation(), origin.through),
            manifest_sha256: origin.digest,
            activation_scope: self.stream.activation_scope,
        }))
    }

    pub(super) async fn install_restored_state(
        &mut self,
        lease: Lease,
        transactions: TransactState,
        prepared: Option<PreparedRestore>,
        origin: RestoreOrigin,
        files: Vec<ObjectId>,
        recovery_operation: Option<Uuid>,
        check_source: impl AsyncFnOnce() -> Result<()>,
    ) -> Result<BranchCut> {
        let through = self.state().head;
        let generation = self.state().generation;
        let staged = self.writer.as_ref().is_some_and(|writer| writer.restore_operation.is_some());
        let until = if staged { i64::MIN } else { lease.until };
        let cut = transactions.index().head();
        let coordinates = JournalCoordinates {
            offset: cut.basis.position().saturating_sub(through.0),
            origin: Some(origin),
        };
        coordinates.position(next(next(through)?)?)?;
        let (recovery_base, payload) = if let Some(prepared) = prepared {
            let (object, replay) = prepared.encode(Generation { database: self.options.database, number: generation })?;
            let payload = Committed::restored_checkpoint_payload(cut, until, coordinates)?;
            (Some(RecoveryBase { object, replay }), payload)
        } else {
            (None, Committed::checkpoint_payload(&transactions, until, false, coordinates)?)
        };
        let manifest = Manifest {
            sql: None,
            recovery_base,
            files,
            pins: Vec::new(),
            store_holds: Vec::new(),
            journal_holds: Vec::new(),
            payload,
        };
        let image = self.writer.as_mut().ok_or_else(no_writer)?.objects
            .manifest(self.stream.kms.as_ref(), generation, &manifest).await?;
        image.put(self.store.as_ref()).await?;
        if let Some(base) = &manifest.recovery_base {
            tracing::info!(target: "rtdb::recovery", checkpoint = %base.object, bytes = image.ciphertext().len(), "Wrote prepared restore root");
        }
        check_source().await?;
        self.require_authority(lease)?;
        let checkpoint = Checkpoint {
            manifest: image.id(),
            through: through.0,
            key_generation: generation,
            restore: true,
            recovery_operation,
        };
        if staged {
            self.append_checkpoint(lease, checkpoint).await?;
        } else {
            self.install_checkpoint(lease, checkpoint, until, 0).await?;
        }
        Ok(cut)
    }
}

fn recovery_lease_record(record: &Record) -> bool {
    matches!(record, Record::Lease { .. } | Record::WriterRelease { .. })
}

pub(super) async fn portable_attachment_files(
    stream: &Stream, store: &dyn ObjectStore, origin: Option<RestoreOrigin>,
) -> Result<Vec<ObjectId>> {
    Ok(match read_relocation_index(stream, store, origin).await? {
        Some((index_id, relocations)) => relocation_ids(index_id, &relocations).collect(),
        None => Vec::new(),
    })
}

async fn read_relocation_index(
    stream: &Stream, store: &dyn ObjectStore, origin: Option<RestoreOrigin>,
) -> Result<Option<(ObjectId, Vec<BackupFileRelocation>)>> {
    let Some(RestoreOrigin { portable_file_index: Some(index_id), backup, .. }) = origin else {
        return Ok(None);
    };
    let source_database = Uuid::from_bytes(backup.ok_or_else(invalid_backup)?.cut.basis.incarnation());
    let index = read_file_bounded(store, stream.kms.as_ref(), index_id, files::MAX_INDEX_BYTES).await?;
    let relocations = files::decode_relocations(&index.bytes, source_database, index_id)?;
    Ok(Some((index_id, relocations.relocations)))
}

fn relocation_ids(index_id: ObjectId, relocations: &[BackupFileRelocation]) -> impl Iterator<Item = ObjectId> + '_ {
    std::iter::once(index_id).chain(relocations.iter().map(|relocation| relocation.destination_file))
}

fn backup_context(header: &[u8]) -> Context {
    Context::PortableBackup { header_digest: Sha256::digest(header).into() }
}

fn check_attachment_size(size: u64) -> Result<()> {
    if size == 0 || size > PortableBackup::MAX_BYTES as u64 { return Err(invalid_backup()); }
    Ok(())
}

fn check_attachment_version(expected: &[u8; 32], observed: &PhysicalObjectVersion) -> Result<()> {
    if *expected != files::version_digest(observed) {
        return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/backup-prepared-version-changed",
            "A pre-staged backup file no longer resolves to its verified provider version"));
    }
    Ok(())
}

fn require_durable_custody(kms: &dyn Kms) -> Result<()> {
    if !kms.supports_durable_generation_retirement() {
        return Err(Anomaly::unsupported("rtdb/backup-keys", "Portable backups require independently available durable key custody"));
    }
    Ok(())
}

fn invalid_backup() -> Anomaly {
    Anomaly::incorrect("rtdb/invalid-backup", "The portable backup does not identify a valid application cut")
}

fn backup_too_large() -> Anomaly {
    Anomaly::unsupported("rtdb/backup-size", "The portable backup exceeds the maximum size")
}

fn backup_dependencies() -> Anomaly {
    Anomaly::unsupported("rtdb/backup-dependencies", "The application cut needs a portable transfer of its external object or pin inventory")
}

fn nonempty() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/restore-not-empty", "Restore needs a fresh deployment")
}
