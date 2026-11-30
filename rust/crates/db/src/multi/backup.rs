use std::{ops::AsyncFnOnce, sync::Arc};

use legacy_journal::{JournalError, Lsn, StreamId};
use rtdb_crypt::{Context, Generation, Kms, RecoveryKeyHold};
use rtdb_format::journal::{Checkpoint, Manifest, ObjectId, Record};
use rtdb_index::branches::BranchCut;
use rtdb_stream_journal::{HistoryArchive, StreamJournal};
use rtdb_store::{ObjectStore, ObjectVersionHold, read_file_bounded, read_fresh_manifest, read_versioned_file, read_versioned_manifest};
use rtdb_tx::transact::{Receipt, TransactState};
use rtdb_types::{Anomaly, AnomalyCategory, PhysicalObjectVersion, Result, Timestamp, rtdb_v1::Basis};
use sha2::{Digest, Sha256};
use stream_logkeeper::stream::consensus::{ConsensusJournal, authenticated::{Archive, CatalogRoot, Head}};
use uuid::Uuid;

use crate::{journal::{Stream, StreamAuthentication, journal_error}, replay::{BackupAuthentication, BackupSource, Committed, JournalCoordinates, RestoreOrigin}};

use super::{Lease, MultiDatabase, next, no_writer};

const BACKUP_HEADER: &[u8; 8] = b"RTDBBKP\x01";
const BACKUP_FILES_HEADER: &[u8; 8] = b"RTDBBKP\x02";
const AUTHENTICATED_BACKUP_HEADER: &[u8; 8] = b"RTDBBKP\x03";
const AUTHENTICATED_BACKUP_FILES_HEADER: &[u8; 8] = b"RTDBBKP\x04";
const HISTORY_BACKUP_HEADER: &[u8; 8] = b"RTDBHST\x00";
const HISTORY_BACKUP_FILES_HEADER: &[u8; 8] = b"RTDBHST\x01";
const HEADER_BYTES: usize = BACKUP_HEADER.len() + Basis::WIDTH + 8 + 8;

mod files;
pub use files::BackupFileRelocation;
use files::ArchivedFiles;
mod salvage;
pub use salvage::{RecoveryBackup, SalvageEvidence, SalvageSource, SalvagedBackup};

pub struct PortableBackup(Vec<u8>);

pub use rtdb_lineage::AuthenticatedCut;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstallationAnchor {
    pub catalog: Uuid,
    pub catalog_root: CatalogRoot,
    pub position: Lsn,
}

impl InstallationAnchor {
    pub fn valid(self) -> bool {
        !self.catalog.is_nil() && self.catalog_root.0 != [0; 32] && self.position.0 != 0
    }

    pub fn is_in(self, cut: AuthenticatedCut) -> bool {
        cut.head.catalog == self.catalog && cut.catalog_root == self.catalog_root && cut.head.size >= self.position.0
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum ArchiveEncoding {
    Catalog,
    History,
}

/// The restored checkpoint a custody hold keeps: its position, the position it
/// covers through, and the digest of its exact record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckpointRef {
    pub at: Lsn,
    pub through: Lsn,
    pub record_sha256: [u8; 32],
}

/// The custody `Hold` an installer wrote beside the restored checkpoint: the
/// recovery operation it names, the position of the `Hold` record, and the
/// checkpoint it keeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HoldRef {
    pub id: Uuid,
    pub at: Lsn,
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
    with_files: bool,
    proof: Option<(ArchiveEncoding, &'a [u8])>,
    context: &'a [u8],
    ciphertext: &'a [u8],
}

impl<'a> BackupHeader<'a> {
    fn parse(bytes: &'a [u8]) -> Result<Self> {
        if bytes.len() > PortableBackup::MAX_BYTES { return Err(backup_too_large()); }
        let (header, body) = bytes.split_first_chunk::<HEADER_BYTES>().ok_or_else(invalid_backup)?;
        let (with_files, encoding) = match &header[..BACKUP_HEADER.len()] {
            marker if marker == BACKUP_HEADER => (false, None),
            marker if marker == BACKUP_FILES_HEADER => (true, None),
            marker if marker == AUTHENTICATED_BACKUP_HEADER => (false, Some(ArchiveEncoding::Catalog)),
            marker if marker == AUTHENTICATED_BACKUP_FILES_HEADER => (true, Some(ArchiveEncoding::Catalog)),
            marker if marker == HISTORY_BACKUP_HEADER => (false, Some(ArchiveEncoding::History)),
            marker if marker == HISTORY_BACKUP_FILES_HEADER => (true, Some(ArchiveEncoding::History)),
            _ => return Err(invalid_backup()),
        };
        let coordinates = &header[BACKUP_HEADER.len()..];
        let (basis, coordinates) = coordinates.split_first_chunk::<{ Basis::WIDTH }>().unwrap();
        let (time, lsn) = coordinates.split_first_chunk::<8>().unwrap();
        let basis = Basis::from_bytes(basis)?;
        let through_lsn = Lsn(u64::from_be_bytes(lsn.try_into().unwrap()));
        if basis.incarnation() == [0; 16] || through_lsn.0 == 0 { return Err(invalid_backup()); }
        let (proof, ciphertext) = if let Some(encoding) = encoding {
            let (length, body) = body.split_first_chunk::<4>().ok_or_else(invalid_backup)?;
            let (proof, ciphertext) = body.split_at_checked(u32::from_be_bytes(*length) as usize).ok_or_else(invalid_backup)?;
            (Some((encoding, proof)), ciphertext)
        } else {
            (None, body)
        };
        Ok(Self {
            cut: BranchCut { basis, system_time: Timestamp(i64::from_be_bytes(*time)) },
            through_lsn, with_files, proof, context: &bytes[..bytes.len() - ciphertext.len()], ciphertext,
        })
    }

    fn archive(&self) -> Result<Option<Archive>> {
        let Some((encoding, mut proof)) = self.proof else { return Ok(None); };
        if encoding != ArchiveEncoding::Catalog {
            return Err(invalid_backup());
        }
        let archive = Archive::read_from(&mut proof).map_err(|_| invalid_backup())?;
        if !proof.is_empty() { return Err(invalid_backup()); }
        let source = archive_cut(&archive);
        if !source.matches(self.cut.basis.incarnation(), self.through_lsn) { return Err(invalid_backup()); }
        Ok(Some(archive))
    }

    fn history_archive(&self, application: rtdb_lineage::ApplicationStream<'_>) -> Result<HistoryArchive> {
        let Some((ArchiveEncoding::History, mut proof)) = self.proof else { return Err(invalid_backup()); };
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

    async fn open(&self, kms: &dyn Kms) -> Result<(TransactState, Option<ArchivedFiles>, Generation)> {
        let incarnation = Uuid::from_bytes(self.cut.basis.incarnation());
        let plaintext = rtdb_crypt::open(kms, incarnation, backup_context(self.context), self.ciphertext).await?;
        let generation = plaintext.generation;
        let (transactions, files) = if self.with_files {
            let (transactions, files) = ArchivedFiles::decode(plaintext, self.cut)?;
            (transactions, Some(files))
        } else {
            (TransactState::decode_binary_checkpoint(&plaintext.bytes, self.cut)?, None)
        };
        Ok((transactions, files, generation))
    }

}

fn archive_cut(archive: &Archive) -> AuthenticatedCut {
    AuthenticatedCut { head: archive.signed_head.head, catalog_root: archive.certification.history.genesis.root() }
}

impl PortableBackup {
    pub const MAX_BYTES: usize = 256 << 20;

    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }

    pub fn lineage_archive(bytes: &[u8], catalog_root: CatalogRoot) -> Result<Option<Archive>> {
        let archive = BackupHeader::parse(bytes)?.archive()?;
        if let Some(archive) = &archive {
            archive.verify(catalog_root).map_err(|_| invalid_backup())?;
        }
        Ok(archive)
    }

    /// Opens a portable history proof using the caller's application binding.
    pub fn history_archive(bytes: &[u8], application: rtdb_lineage::ApplicationStream<'_>) -> Result<HistoryArchive> {
        BackupHeader::parse(bytes)?.history_archive(application)
    }

    pub async fn verify(bytes: &[u8], source_kms: Arc<dyn Kms>) -> Result<VerifiedBackup> {
        require_durable_custody(source_kms.as_ref())?;
        let header = BackupHeader::parse(bytes)?;
        let source = header.archive()?.map(|archive| -> Result<AuthenticatedCut> {
            let source = archive_cut(&archive);
            archive.verify(source.catalog_root).map_err(|_| invalid_backup())?;
            Ok(source)
        }).transpose()?;
        let (transactions, files, generation) = header.open(source_kms.as_ref()).await?;
        let source = BackupSource {
            cut: header.cut,
            through_lsn: header.through_lsn,
            authentication: BackupAuthentication { source, ..Default::default() },
        };
        VerifiedBackup::assemble(source, Sha256::digest(bytes).into(), transactions, files, source_kms, generation, header.proof.is_some()).await
    }

    /// Verifies a writer-driven backup against the independently configured source binding.
    pub async fn verify_history(bytes: &[u8], source: &SalvageSource<'_>) -> Result<RecoveryBackup> {
        let application = rtdb_lineage::ApplicationStream { stream: source.stream, anchor: source.journal.anchor() };
        Self::verify_history_for(bytes, source.database, application, source.kms.clone()).await
    }

    /// Reopens an exact backup without consulting the live source journal or object store.
    pub async fn verify_history_for(
        bytes: &[u8], database: Uuid, application: rtdb_lineage::ApplicationStream<'_>, kms: Arc<dyn Kms>,
    ) -> Result<RecoveryBackup> {
        require_durable_custody(kms.as_ref())?;
        let header = BackupHeader::parse(bytes)?;
        if header.cut.basis.incarnation() != *database.as_bytes() {
            return Err(invalid_backup());
        }
        let archive = header.history_archive(application)?;
        let cut = archive.cut();
        let (transactions, files, generation) = header.open(kms.as_ref()).await?;
        let restore = BackupSource {
            cut: header.cut,
            through_lsn: header.through_lsn,
            authentication: BackupAuthentication::default(),
        };
        let backup = VerifiedBackup::assemble(
            restore, Sha256::digest(bytes).into(), transactions, files, kms, generation, true,
        ).await?;
        Ok(RecoveryBackup::portable(backup, cut, Arc::new(archive)))
    }

    fn header_len(proof: Option<&(ArchiveEncoding, Vec<u8>)>) -> usize {
        HEADER_BYTES + proof.map_or(0, |(_, proof)| 4 + proof.len())
    }

    async fn seal(
        kms: &dyn Kms, generation: Generation, cut: BranchCut, through_lsn: Lsn,
        proof: Option<(ArchiveEncoding, Vec<u8>)>, with_files: bool, body: &[u8],
    ) -> Result<Self> {
        let header_len = Self::header_len(proof.as_ref());
        let body_limit = Self::MAX_BYTES.checked_sub(header_len).ok_or_else(backup_too_large)?;
        if body.len() > body_limit {
            return Err(backup_too_large());
        }
        let mut header = Vec::with_capacity(header_len);
        header.extend_from_slice(match (with_files, proof.as_ref().map(|(encoding, _)| *encoding)) {
            (false, None) => BACKUP_HEADER,
            (true, None) => BACKUP_FILES_HEADER,
            (false, Some(ArchiveEncoding::Catalog)) => AUTHENTICATED_BACKUP_HEADER,
            (true, Some(ArchiveEncoding::Catalog)) => AUTHENTICATED_BACKUP_FILES_HEADER,
            (false, Some(ArchiveEncoding::History)) => HISTORY_BACKUP_HEADER,
            (true, Some(ArchiveEncoding::History)) => HISTORY_BACKUP_FILES_HEADER,
        });
        header.extend_from_slice(&cut.basis.to_bytes());
        header.extend_from_slice(&cut.system_time.0.to_be_bytes());
        header.extend_from_slice(&through_lsn.0.to_be_bytes());
        if let Some((_, proof)) = proof {
            let length = u32::try_from(proof.len()).map_err(|_| backup_too_large())?;
            header.extend_from_slice(&length.to_be_bytes());
            header.extend_from_slice(&proof);
        }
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
    source_kms: Arc<dyn Kms>,
    source_generation: Generation,
}

impl VerifiedBackup {
    /// The install input of any source, a portable backup or a salvaged
    /// survivor: the checkpoint must be portable, and the source keys must
    /// still be readable.
    async fn assemble(
        source: BackupSource, manifest_sha256: [u8; 32], transactions: TransactState, files: Option<ArchivedFiles>,
        source_kms: Arc<dyn Kms>, source_generation: Generation, authenticated: bool,
    ) -> Result<Self> {
        if authenticated {
            transactions.require_authenticated_portable_checkpoint()?;
        } else {
            transactions.require_portable_checkpoint()?;
        }
        source_kms.check_readable(source_generation).await?;
        Ok(Self { source, manifest_sha256, transactions, files, source_kms, source_generation })
    }

    pub fn signed_source_cut(&self) -> Option<rtdb_lineage::SignedApplicationCut> {
        self.source.authentication.signed_source
    }

    pub fn authenticated_cut(&self) -> Option<AuthenticatedCut> {
        self.source.authentication.source
    }

    pub fn lineage_proof_bytes<'a>(&self, bytes: &'a [u8]) -> Result<Option<&'a [u8]>> {
        if <[u8; 32]>::from(Sha256::digest(bytes)) != self.manifest_sha256 {
            return Err(invalid_backup());
        }
        Ok(BackupHeader::parse(bytes)?.proof.map(|(_, bytes)| bytes))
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
        self.source_kms.check_readable(self.source_generation).await?;
        self.transactions.tx_status(key)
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
    pub fn signed_source_cut(&self) -> Option<rtdb_lineage::SignedApplicationCut> {
        self.source.authentication.signed_source
    }

    pub fn authenticated_cut(&self) -> Option<AuthenticatedCut> {
        self.source.authentication.source
    }

    pub fn signed_installation_anchor(&self) -> Option<rtdb_lineage::SignedInstallationAnchor> {
        self.source.authentication.signed_installation
    }

    pub fn installation_anchor(&self) -> Option<InstallationAnchor> {
        self.source.authentication.installation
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
        self.portable_backup_from(None).await
    }

    pub async fn portable_backup_with_history(&mut self, journal: &StreamJournal) -> Result<PortableBackup> {
        self.portable_backup_from(Some(journal)).await
    }

    async fn portable_backup_from(&mut self, history: Option<&StreamJournal>) -> Result<PortableBackup> {
        Box::pin(async move {
            require_durable_custody(self.stream.kms.as_ref())?;
            self.refresh().await?;
            self.require_active()?;
            let writer_lease = if history.is_some() || self.stream.immutable_history() {
                None
            } else {
                Some(self.authority()?)
            };
            self.require_destroyed_generation()?;
            let state = self.state();
            let through_lsn = state.head;
            if through_lsn.0 == 0 {
                return Err(invalid_backup());
            }
            let generation = Generation { database: self.options.database, number: state.generation };
            if writer_lease.is_some() {
                let writer = self.writer.as_ref().ok_or_else(no_writer)?;
                if writer.pipeline.next_position() != state.coordinates.position(next(through_lsn)?)? {
                    return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/backup-pending-writes", "The writer is settling an admitted transaction"));
                }
            }
            if state.records.iter().any(|record| matches!(record, Record::Tx { objects, .. } if !objects.is_empty())) {
                return Err(backup_dependencies());
            }
            let read_epoch = writer_lease.map_or(state.epoch, |lease| lease.epoch);
            let closure = state.closure_inputs().without_ranked_catalogues()
                .resolve(&self.stream, self.store.as_ref(), read_epoch).await?;
            if closure.pins().next().is_some() || closure.contains_pinned_files() {
                return Err(backup_dependencies());
            }
            let transactions = if writer_lease.is_some() { self.durable_transactions() } else { &state.transactions };
            let cut = transactions.index().head();
            let proof = if let Some(journal) = history {
                let stream = self.journal_stream();
                let archive = journal.archive(stream, through_lsn).await.map_err(|error| match error {
                    rtdb_stream_journal::JournalError::Unavailable => Anomaly::new(
                        AnomalyCategory::Unavailable, "rtdb/backup-cut-unavailable",
                        "The exact backup head has no readable certificate",
                    ),
                    error => journal_error(legacy_journal::legacy_error(error)),
                })?;
                let source = archive.cut();
                if source.stream() != stream || source.end() != through_lsn || archive.verify(journal.anchor()).is_err() {
                    return Err(invalid_backup());
                }
                let mut proof = Vec::new();
                archive.write_to(&mut proof).map_err(|_| invalid_backup())?;
                Some((ArchiveEncoding::History, proof))
            } else if let Some(journal) = &self.stream.authenticated_journal {
                let stream = self.journal_stream();
                if has_authentication(journal, stream).await? {
                    let archive = journal.authenticated_archive(stream, Some(through_lsn.0)).await.map_err(journal_error)?;
                    let source = archive_cut(&archive);
                    if !source.matches(self.incarnation(), through_lsn) {
                        return Err(invalid_backup());
                    }
                    archive.verify(source.catalog_root).map_err(|_| invalid_backup())?;
                    let mut proof = Vec::new();
                    archive.write_to(&mut proof).map_err(|_| invalid_backup())?;
                    Some((ArchiveEncoding::Catalog, proof))
                } else {
                    None
                }
            } else {
                None
            };
            let checkpoint = if proof.is_some() {
                transactions.encode_authenticated_portable_checkpoint()?
            } else {
                transactions.require_portable_checkpoint()?;
                transactions.encode_binary_checkpoint()?
            };
            let header_len = PortableBackup::header_len(proof.as_ref());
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
                    files::append_archive_file(&mut body, id, &file.bytes)?;
                }
                bytes::Bytes::from(body)
            } else {
                checkpoint
            };
            let backup = PortableBackup::seal(
                self.stream.kms.as_ref(), generation, cut, through_lsn, proof, with_files, &body,
            ).await?;
            if let Some(lease) = writer_lease {
                self.require_authority(lease)?;
            }
            Ok(backup)
        }).await
    }

    pub async fn install_portable_backup(&mut self, backup: VerifiedBackup) -> Result<InstalledBackup> {
        self.install_portable_backup_with_custody(backup, None, None).await
    }

    /// Writes the recovery custody `Hold` for `operation` beside the restored
    /// checkpoint. Use it where the destination key is held elsewhere.
    pub async fn install_portable_backup_holding_journal(
        &mut self, backup: VerifiedBackup, operation: Uuid,
    ) -> Result<InstalledBackup> {
        self.install_portable_backup_with_custody(backup, None, Some(operation)).await
    }

    /// Retains the destination generation for the selected authority and recovery operation before writing a commissioned backup,
    /// then writes the operation's `Hold` right after the restored checkpoint.
    /// A fresh install requires the destination writer lease.
    /// A retry of an installed backup requires the original active hold, and writes the `Hold` when the crash came before it.
    pub async fn install_portable_backup_holding_key(
        &mut self, backup: VerifiedBackup, hold: RecoveryKeyHold,
    ) -> Result<InstalledBackup> {
        self.install_portable_backup_with_custody(backup, Some(hold), Some(hold.operation)).await
    }

    async fn install_portable_backup_with_custody(
        &mut self, backup: VerifiedBackup, hold: Option<RecoveryKeyHold>, operation: Option<Uuid>,
    ) -> Result<InstalledBackup> {
        Box::pin(async move {
            let VerifiedBackup { mut source, manifest_sha256, mut transactions, files, source_kms, source_generation } = backup;
            if source.cut.basis.incarnation() == self.incarnation() {
                return Err(Anomaly::incorrect("rtdb/restore-same-deployment", "Restore needs a fresh deployment identity"));
            }
            self.refresh().await?;
            self.require_active()?;
            if let Some(installed) = self.applied_backup()? {
                if installed.manifest_sha256 == manifest_sha256 && installed.source.cut == source.cut
                    && installed.source.through_lsn == source.through_lsn
                    && installed.authenticated_cut() == source.authentication.source
                    && installed.signed_source_cut() == source.authentication.signed_source
                {
                    self.verify_installed_files().await?;
                    if let Some(hold) = hold {
                        self.check_backup_key_hold(hold, self.staged_backup_checkpoint()?.key_generation)?;
                        self.stream.kms.require_recovery_key(hold).await?;
                    }
                    if let Some(operation) = operation {
                        self.hold_restored_checkpoint(operation).await?;
                    }
                    return Ok(installed);
                }
                return Err(nonempty());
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
            source_kms.check_readable(source_generation).await?;
            transactions.restore_in(self.incarnation())?;
            if let Some(hold) = hold {
                self.check_backup_key_hold(hold, state.generation)?;
                self.stream.kms.retain_recovery_key(hold).await?;
            }
            let (portable_file_index, destination_files) = match files {
                Some(files) => {
                    let mut relocations = Vec::with_capacity(files.entries().len());
                    for (source_file, bytes) in files.entries() {
                        source_kms.check_readable(source_generation).await?;
                        let destination_file = self.write_file(bytes).await?;
                        relocations.push(BackupFileRelocation { source_file, destination_file });
                    }
                    source_kms.check_readable(source_generation).await?;
                    let index = self.write_file(&files::encode_relocations(&relocations)?).await?;
                    (Some(index), relocation_ids(index, &relocations).collect())
                }
                None => (None, Vec::new()),
            };
            if source.authentication.signed_source.is_some() {
                if let Some(journal) = &self.stream.history {
                    source.authentication.signed_installation = Some(rtdb_lineage::SignedInstallationAnchor {
                        journal: journal.anchor().journal().0,
                        stream: self.journal_stream(),
                        position: next(self.state().head)?,
                    });
                }
            } else if let Some(journal) = &self.stream.authenticated_journal
                && has_authentication(journal, self.journal_stream()).await?
            {
                let history = journal.catalog_history().await.map_err(journal_error)?;
                let anchor = InstallationAnchor {
                    catalog: history.genesis.catalog,
                    catalog_root: history.genesis.root(),
                    position: next(self.state().head)?,
                };
                if !anchor.valid() { return Err(invalid_backup()); }
                source.authentication.installation = Some(anchor);
            }
            let origin = RestoreOrigin {
                digest: manifest_sha256,
                through: source.cut.basis.position(),
                source: None,
                backup: Some(source),
                portable_file_index,
            };
            let cut = self.install_restored_state(lease, transactions, origin, destination_files, async || {
                source_kms.check_readable(source_generation).await
            }).await?;
            if let Some(operation) = operation {
                self.hold_restored_checkpoint(operation).await?;
            }
            Ok(InstalledBackup {
                source,
                destination_basis: cut.basis,
                manifest_sha256,
                activation_scope: self.stream.activation_scope,
            })
        }).await
    }

    /// The restored checkpoint when it is still the retained base: the first
    /// record the journal keeps, so the installer's `Hold` sits at `at + 1`.
    fn restored_base(&self) -> Option<&crate::replay::ReplayBase> {
        self.state().base.as_ref().filter(|base| base.checkpoint.restore)
    }

    /// Writes the recovery custody `Hold` for `operation` right after the
    /// restored checkpoint, unless it is already there. A restore that
    /// crashed before it is finished by the retry. Once anything follows the
    /// checkpoint, a missing hold stays missing and the attester refuses.
    async fn hold_restored_checkpoint(&mut self, operation: Uuid) -> Result<()> {
        let id = *operation.as_bytes();
        let Some(at) = self.restored_base().map(|base| base.announced) else {
            return Err(invalid_backup());
        };
        if self.state().head == at {
            return self.hold_journal(id, at, None).await;
        }
        if self.state().holds.contains(id)
            && self.installed_hold().await?.is_some_and(|hold| hold.id == operation)
        {
            return Ok(());
        }
        Err(invalid_backup())
    }

    /// The custody `Hold` an installer wrote beside the restored checkpoint, or
    /// `None` when the journal holds no such record. It reads only: the record
    /// after the restored checkpoint must be a `Hold` whose `from` the floor
    /// still covers, and each of the two records is proved included in the
    /// journal's signed history at the observed head.
    pub async fn installed_hold(&mut self) -> Result<Option<HoldRef>> {
        self.refresh().await?;
        self.require_active()?;
        let Some(base) = self.restored_base() else {
            return Ok(None);
        };
        let (checkpoint_at, checkpoint) = (base.announced, base.checkpoint.clone());
        let hold_at = next(checkpoint_at)?;
        let (head, floor) = (self.state().head, self.state().floor);
        if head < hold_at || floor > checkpoint_at {
            return Ok(None);
        }
        let page = self.stream.read_through(checkpoint_at, head).await.map_err(journal_error)?;
        let [(first, checkpoint_bytes), (second, hold_bytes), ..] = page.records.as_slice() else {
            return Ok(None);
        };
        if (*first, *second) != (checkpoint_at, hold_at) || page.floor != floor {
            return Err(invalid_backup());
        }
        let announced = self.stream.decode_unproven(checkpoint_at, checkpoint_bytes).await?;
        if !matches!(announced.record, Record::Checkpoint(announced) if announced == checkpoint) {
            return Err(invalid_backup());
        }
        let hold = match self.stream.decode_unproven(hold_at, hold_bytes).await?.record {
            Record::Hold(hold) if hold.from <= checkpoint_at.0 && hold.from >= floor.0 && hold.until.is_none() => hold,
            _ => return Ok(None),
        };
        let stream = self.journal_stream();
        if let Some(journal) = &self.stream.history {
            for (at, bytes) in [(checkpoint_at, checkpoint_bytes), (hold_at, hold_bytes)] {
                let inclusion = journal.inclusion(stream, at, head).await.map_err(|error| journal_error(legacy_journal::legacy_error(error)))?;
                let leaf = inclusion.verify(journal.anchor()).map_err(|_| invalid_backup())?;
                if leaf.at != at || leaf.stream != stream || leaf.payload_sha256 != <[u8; 32]>::from(Sha256::digest(bytes)) {
                    return Err(invalid_backup());
                }
            }
        } else if let Some(journal) = &self.stream.authenticated_journal {
            let root = journal.catalog_history().await.map_err(journal_error)?.genesis.root();
            for (at, bytes) in [(checkpoint_at, checkpoint_bytes), (hold_at, hold_bytes)] {
                let inclusion = journal.inclusion(stream, at, Some(head.0)).await.map_err(journal_error)?;
                let leaf = inclusion.verify(root).map_err(|_| invalid_backup())?;
                if leaf.at != at || leaf.stream != stream || leaf.payload_sha256 != <[u8; 32]>::from(Sha256::digest(bytes)) {
                    return Err(invalid_backup());
                }
            }
        }
        Ok(Some(HoldRef {
            id: Uuid::from_bytes(hold.id),
            at: hold_at,
            checkpoint: CheckpointRef {
                at: checkpoint_at,
                through: Lsn(checkpoint.through),
                record_sha256: Sha256::digest(checkpoint_bytes).into(),
            },
        }))
    }

    /// Whether custody is over: the journal's `Unhold` released the hold and a
    /// newer base moved the floor above the held checkpoint. Anyone with the
    /// journal's keys verifies it by reading.
    pub async fn hold_released(&mut self, hold: &HoldRef) -> Result<bool> {
        self.refresh().await?;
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
        self.refresh().await?;
        self.require_active()?;
        self.verify_installed_files().await?;
        self.applied_backup()
    }

    pub async fn installed_backup_file_relocations(&mut self) -> Result<Vec<BackupFileRelocation>> {
        self.refresh().await?;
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
        self.refresh().await?;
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
        let members = &manifest.contents().files;
        if members.iter().any(|file| file.database != self.options.database) {
            return Err(invalid_backup());
        }
        let mut versions = Vec::with_capacity(members.len() + 2);
        versions.push(checkpoint_version);
        let index_id = state.coordinates.origin.and_then(|origin| origin.portable_file_index);
        if let Some(index_id) = index_id {
            if !members.contains(&index_id) {
                return Err(invalid_backup());
            }
            let (index, version) = read_versioned_file(store, kms, index_id, files::MAX_INDEX_BYTES, holds).await?;
            let relocations = files::decode_relocations(&index.bytes, installed.source_incarnation(), index_id)?;
            if relocations.iter().any(|relocation| !members.contains(&relocation.destination_file)) {
                return Err(invalid_backup());
            }
            versions.push(version);
        }
        for &file in members {
            if Some(file) != index_id {
                let (_, version) = read_versioned_file(store, kms, file, PortableBackup::MAX_BYTES, holds).await?;
                versions.push(version);
            }
        }
        versions.push(self.token_keys.read_object_version(checkpoint.key_generation, kms, holds).await?);
        let hold = self.installed_hold().await?;
        self.refresh().await?;
        if self.state().head != head || self.staged_backup_checkpoint()? != &checkpoint {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/backup-installation-changed",
                "The staged backup changed during the object hold readback"));
        }
        Ok(BackupObjectReadback {
            installation: installed, journal_head: head, hold, checkpoint: checkpoint.manifest,
            generation: manifest.generation, versions,
        })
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
        let checkpoint = self.installed_backup_checkpoint()?;
        let state = self.state();
        let restored = self.restored_base().map(|base| base.announced.0);
        let custody_index = restored.and_then(|at| {
            let offset = at.checked_sub(state.floor.0)?.checked_add(1)?;
            usize::try_from(offset).ok()
        });
        if state.records.iter().enumerate().any(|(index, record)| {
            !record.permits_fresh_restore() && match record {
                Record::Checkpoint(selected) if selected == checkpoint => false,
                Record::Hold(hold) if Some(index) == custody_index && Some(hold.from) == restored && hold.until.is_none() => false,
                _ => true,
            }
        }) {
            return Err(backup_dependencies());
        }
        Ok(checkpoint)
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
        origin: RestoreOrigin,
        files: Vec<ObjectId>,
        check_source: impl AsyncFnOnce() -> Result<()>,
    ) -> Result<BranchCut> {
        let through = self.state().head;
        let generation = self.state().generation;
        let cut = transactions.index().head();
        let coordinates = JournalCoordinates {
            offset: cut.basis.position().saturating_sub(through.0),
            origin: Some(origin),
        };
        coordinates.position(next(next(through)?)?)?;
        let manifest = Manifest {
            files,
            pins: Vec::new(),
            store_holds: Vec::new(),
            payload: Committed::checkpoint_payload(&transactions, lease.until, false, coordinates)?,
        };
        let image = self.writer.as_mut().ok_or_else(no_writer)?.objects
            .manifest(self.stream.kms.as_ref(), generation, &manifest).await?;
        image.put(self.store.as_ref()).await?;
        check_source().await?;
        self.require_authority(lease)?;
        self.install_checkpoint(lease, Checkpoint {
            manifest: image.id(),
            through: through.0,
            key_generation: generation,
            restore: true,
        }, lease.until, 0).await?;
        Ok(cut)
    }
}

async fn has_authentication(journal: &ConsensusJournal, stream: StreamId) -> Result<bool> {
    match StreamAuthentication::of(journal, stream).await.map_err(journal_error)? {
        StreamAuthentication::Authenticated => Ok(true),
        StreamAuthentication::Unsupported => Ok(false),
        StreamAuthentication::Missing => Err(journal_error(JournalError::NotFound)),
    }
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
    Ok(Some((index_id, relocations)))
}

fn relocation_ids(index_id: ObjectId, relocations: &[BackupFileRelocation]) -> impl Iterator<Item = ObjectId> + '_ {
    std::iter::once(index_id).chain(relocations.iter().map(|relocation| relocation.destination_file))
}

fn backup_context(header: &[u8]) -> Context {
    Context::PortableBackup { header_digest: Sha256::digest(header).into() }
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
