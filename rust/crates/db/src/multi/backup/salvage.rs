//! A backup salvaged from the survivor of a lost ensemble (S2, section 4.8).
//!
//! After a quorum loss one keeper still holds the newest certified head it
//! saw, its records through that cut `S`, and the signed leaves of every
//! record. `SalvagedBackup::collect` turns that survivor into the same
//! [`VerifiedBackup`] a portable backup yields: the base checkpoint `B(F)` of
//! its floor plus the records `[F, S]`, replayed to `S`. Salvage is usable
//! only when R1–R5 hold. Selection considers the greatest cut it can restore
//! and refuses disagreement between authenticated prefixes:
//!
//! - R1: the cut and its archive verify against the source anchor and name the
//!   predecessor stream.
//! - R2: the floor's base is announced at or below `S`, and its manifest reads.
//! - R3: the records are contiguous through `S`, and each one's SHA-256 is the
//!   leaf it was signed as.
//! - R4: `S` is at or above the published lineage floor.
//! - R5: no other reachable keeper reports a different record at or below `S`.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_crypt::{Generation, Kms};
use rtdb_format::journal::{Checkpoint, ObjectId, Record};
use rtdb_store::{ObjectStore, read_file_bounded, read_fresh_manifest};
use rtdb_stream_journal::{
    AuthenticatedCut, BoxFuture, Epoch, Genesis, HistoryArchive, Journal, JournalError, JournalTrustAnchor,
    KeeperRef, Lsn, Page, Result as JournalResult, StreamId, StreamJournal, Survivor,
};
use rtdb_tx::transact::TransactState;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use sha2::{Digest, Sha256};
use uuid::Uuid;

#[cfg(test)]
mod dst;
#[cfg(test)]
pub(in crate::multi) use dst::replay_test_retained;

use super::{
    ArchivedFiles, BackupAuthentication, BackupSource, HEADER_BYTES, PortableBackup, VerifiedBackup, backup_dependencies, backup_too_large,
    files, invalid_backup, read_relocation_index, relocation_ids, require_durable_custody, signed_cut,
};
use crate::{
    ActivationScope,
    journal::{Entry, Stream, journal_error},
    replay::{Committed, ReplayError},
};

/// Records read from the survivor in one call.
const PAGE: usize = 256;
/// Domain of the digest that names a salvaged cut, as the manifest digest
/// names a portable backup.
const SALVAGE_DIGEST: &[u8] = b"RTDBSALV\x01";

async fn phase<T, E>(
    name: &'static str, stream: StreamId, work: impl std::future::Future<Output = std::result::Result<T, E>>,
) -> std::result::Result<T, E> {
    let started = std::time::Instant::now();
    let result = work.await;
    tracing::info!(target: "rtdb::recovery", phase = name, ?stream, elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
        succeeded = result.is_ok(), "recovery phase");
    result
}

/// What salvage reads and replays: the lost stream, and the database's keys
/// and object store, which the lost ensemble did not hold.
pub struct SalvageSource<'a> {
    pub journal: &'a StreamJournal,
    pub stream: StreamId,
    pub database: Uuid,
    pub activation_scope: Option<ActivationScope>,
    pub kms: Arc<dyn Kms>,
    pub store: &'a dyn ObjectStore,
}

#[derive(Default)]
pub struct SalvageEvidence {
    highest: Option<Arc<HistoryArchive>>,
}

impl SalvageEvidence {
    pub fn require_agreement(&self, archive: &HistoryArchive) -> Result<()> {
        if let Some(survivor) = &self.highest {
            agree(survivor, archive)?;
        }
        Ok(())
    }
}

/// A restorable checkpoint and its certified prefix under one journal anchor.
pub struct RecoveryBackup {
    pub(super) backup: VerifiedBackup,
    cut: AuthenticatedCut,
    pub(super) archive: Arc<HistoryArchive>,
}

impl RecoveryBackup {
    pub(super) fn portable(backup: VerifiedBackup, cut: AuthenticatedCut, archive: Arc<HistoryArchive>) -> Self {
        Self { backup, cut, archive }
    }

    pub fn cut(&self) -> &AuthenticatedCut {
        &self.cut
    }

    pub fn archive(&self) -> &HistoryArchive {
        &self.archive
    }

    pub fn manifest_sha256(&self) -> [u8; 32] {
        self.backup.manifest_sha256()
    }

    /// Seals the selected material as one portable backup so staging can
    /// resume from the same cut after the live source changes or disappears.
    pub async fn portable_package(&self) -> Result<PortableBackup> {
        let mut history = Vec::new();
        self.archive.write_to(&mut history).map_err(|_| invalid_backup())?;
        self.backup.package_checkpoint(&history).await
    }

    pub async fn package_with_prepared_files(&self, prepared: &super::PreparedBackupFiles<'_>) -> Result<Option<PortableBackup>> {
        let Some(files) = &self.backup.files else { return Ok(None); };
        let mut receipts = BTreeMap::new();
        for (source, attachment) in files.entries() {
            if matches!(attachment, files::Attachment::Inline(_)) && let Some(receipt) = prepared.lookup(source).await? {
                receipts.insert(source, receipt);
            }
        }
        if receipts.is_empty() { return Ok(None); }
        let checkpoint = self.backup.transactions.encode_authenticated_portable_checkpoint()?;
        let mut body = files::archive_prefix(&checkpoint, files.entries().len())?;
        for (source, attachment) in files.entries() {
            let attachment = receipts.get(&source).map_or(attachment, |receipt| files::Attachment::Prepared(receipt));
            files::append_archive_file(&mut body, source, attachment)?;
        }
        self.package(&body, true).await.map(Some)
    }

    async fn package(&self, body: &[u8], with_files: bool) -> Result<PortableBackup> {
        let mut history = Vec::new();
        self.archive.write_to(&mut history).map_err(|_| invalid_backup())?;
        PortableBackup::seal(
            self.backup.custody_keys.as_ref(), self.backup.custody_generation,
            self.backup.source.cut, self.backup.source.through_lsn,
            &history, super::BackupFormat::checkpoint(with_files), body,
        ).await
    }

    pub fn into_backup(self) -> VerifiedBackup {
        self.backup
    }

    /// Chooses the greatest restorable cut shared by the source's trust domain.
    pub async fn select(source: &SalvageSource<'_>, lineage_floor: Lsn, portable: Vec<Self>) -> Result<Self> {
        let (backup, _) = Self::select_with_evidence(source, lineage_floor, portable, &mut SalvageEvidence::default()).await?;
        Ok(backup)
    }

    /// Also reports the keeper that supplied the selection, if any, and retains
    /// the greatest authenticated prefix for comparison with a concurrent choice.
    pub async fn select_with_evidence(
        source: &SalvageSource<'_>, lineage_floor: Lsn, portable: Vec<Self>, evidence: &mut SalvageEvidence,
    ) -> Result<(Self, Option<KeeperRef>)> {
        Self::select_with_prepared_files(source, lineage_floor, portable, evidence, None).await
    }

    pub async fn select_with_prepared_files(
        source: &SalvageSource<'_>, lineage_floor: Lsn, portable: Vec<Self>, evidence: &mut SalvageEvidence,
        prepared: Option<&super::PreparedBackupFiles<'_>>,
    ) -> Result<(Self, Option<KeeperRef>)> {
        require_durable_custody(source.kms.as_ref())?;
        let survivors = phase("discover_survivors", source.stream, source.journal.survivors(source.stream)).await.map_err(journal_error);
        select_backup(source, lineage_floor, survivors, portable, &mut evidence.highest, prepared).await
    }
}

/// A survivor's certified prefix as a backup.
pub struct SalvagedBackup {
    recovery: RecoveryBackup,
    keeper: KeeperRef,
}

impl SalvagedBackup {
    /// Selects the greatest restorable certified prefix among the survivors.
    /// `lineage_floor` is the inclusive minimum already published for this incarnation.
    pub async fn collect(source: &SalvageSource<'_>, lineage_floor: Lsn) -> Result<Self> {
        require_durable_custody(source.kms.as_ref())?;
        let survivors = phase("discover_survivors", source.stream, source.journal.survivors(source.stream)).await.map_err(journal_error)?;
        Self::collect_survivors(source, lineage_floor, survivors, &mut SalvageEvidence::default()).await
    }

    async fn collect_survivors(
        source: &SalvageSource<'_>, lineage_floor: Lsn, survivors: Vec<Survivor>, evidence: &mut SalvageEvidence,
    ) -> Result<Self> {
        let (recovery, keeper) = select_backup(source, lineage_floor, Ok(survivors), Vec::new(), &mut evidence.highest, None).await?;
        Ok(Self { recovery, keeper: keeper.ok_or_else(no_survivor)? })
    }

    async fn restore(
        source: &SalvageSource<'_>, survivor: &Survivor, archive: &Arc<HistoryArchive>, cut: &AuthenticatedCut,
        prepared: Option<&super::PreparedBackupFiles<'_>>,
    ) -> Result<VerifiedBackup> {
        let retained = Arc::new(phase("read_salvage_records", source.stream, read_retained(source, survivor)).await?);
        phase("verify_salvage_records", source.stream, async { retained.check_leaves(archive) }).await?;
        let mut stream = retained.stream(source);
        stream.verified_archive = Some(Arc::clone(archive));
        phase("read_salvage_base", source.stream, retained.check_base(&stream, source.store)).await?;
        phase("replay_salvage", source.stream, Self::replay(source, &stream, cut, prepared)).await
    }

    /// Replays the retained records over their base to the cut and packs the
    /// result as a portable backup does.
    async fn replay(
        source: &SalvageSource<'_>, stream: &Stream, cut: &AuthenticatedCut, prepared: Option<&super::PreparedBackupFiles<'_>>,
    ) -> Result<VerifiedBackup> {
        let end = cut.end();
        let committed = match phase("read_checkpoint_and_replay", source.stream, Committed::read_through(stream, source.store, end, None)).await {
            Ok(committed) => committed,
            Err(ReplayError::Regressed(anomaly) | ReplayError::Failed { error: anomaly, .. }) => return Err(unreplayable(&anomaly)),
        };
        if committed.head != end {
            return Err(records_refused("The retained records stop before the cut"));
        }
        let source_files = portable_source_files(source, stream, &committed).await?;
        backup_at(source, &committed, cut, source_files, prepared).await
    }

    /// The signed cut this backup stops at.
    pub fn cut(&self) -> &AuthenticatedCut {
        self.recovery.cut()
    }

    pub fn keeper(&self) -> KeeperRef {
        self.keeper
    }

    pub fn into_backup(self) -> VerifiedBackup {
        self.recovery.into_backup()
    }
}

pub(super) async fn portable_source_files(
    source: &SalvageSource<'_>, stream: &Stream, committed: &Committed,
) -> Result<Vec<ObjectId>> {
    if committed
        .records
        .iter()
        .any(|record| matches!(record, Record::Tx { objects, .. } if !objects.is_empty()))
    {
        return Err(backup_dependencies());
    }
    let closure = committed
        .closure_inputs()
        .without_ranked_catalogues()
        .resolve(stream, source.store, committed.epoch)
        .await?;
    if closure.pins().next().is_some() || closure.contains_pinned_files() {
        return Err(backup_dependencies());
    }
    let prior_index =
        if let Some((index, relocations)) = read_relocation_index(stream, source.store, committed.coordinates.origin).await? {
            if relocation_ids(index, &relocations).any(|id| !closure.contains(id)) {
                return Err(invalid_backup());
            }
            Some(index)
        } else {
            None
        };
    Ok(closure.files().filter(|id| Some(*id) != prior_index).collect())
}

pub(super) async fn backup_at(
    source: &SalvageSource<'_>, committed: &Committed, cut: &AuthenticatedCut,
    source_files: Vec<ObjectId>, prepared: Option<&super::PreparedBackupFiles<'_>>,
) -> Result<VerifiedBackup> {
    let generation = Generation { database: source.database, number: committed.generation };
    let checkpoint = committed.transactions.encode_authenticated_portable_checkpoint()?;
    let cut_basis = committed.transactions.index().head();
    let body_limit = PortableBackup::MAX_BYTES.checked_sub(HEADER_BYTES).ok_or_else(backup_too_large)?;
    let (transactions, files) = if source_files.is_empty() {
        (TransactState::decode_binary_checkpoint(&checkpoint, cut_basis)?, None)
    } else {
        let mut body = files::archive_prefix(&checkpoint, source_files.len())?;
        phase("read_attached_objects", source.stream, async {
            for id in source_files {
                if let Some(prepared) = prepared && let Some(receipt) = prepared.lookup(id).await? {
                    files::append_archive_file(&mut body, id, files::Attachment::Prepared(&receipt))?;
                    continue;
                }
                let remaining = body_limit.checked_sub(body.len()).ok_or_else(backup_too_large)?;
                let file = read_file_bounded(source.store, source.kms.as_ref(), id, remaining).await?;
                if file.generation != generation {
                    return Err(backup_dependencies());
                }
                files::append_archive_file(&mut body, id, files::Attachment::Inline(&file.bytes))?;
            }
            Ok::<_, Anomaly>(())
        }).await?;
        let plaintext = rtdb_crypt::Plaintext {
            generation,
            bytes: body.into(),
        };
        let (transactions, files) = ArchivedFiles::decode(plaintext, cut_basis)?;
        (transactions, Some(files))
    };
    let through_lsn = committed.head;
    let backup_source = BackupSource {
        cut: cut_basis,
        through_lsn,
        authentication: BackupAuthentication { signed_source: signed_cut(cut), signed_installation: None },
    };
    let manifest_sha256 = salvage_digest(source.stream, cut);
    VerifiedBackup::assemble(backup_source, manifest_sha256, transactions, files, source.kms.clone(), generation).await
}

async fn select_backup(
    source: &SalvageSource<'_>, lineage_floor: Lsn, survivors: Result<Vec<Survivor>>, portable: Vec<RecoveryBackup>,
    highest: &mut Option<Arc<HistoryArchive>>, prepared: Option<&super::PreparedBackupFiles<'_>>,
) -> Result<(RecoveryBackup, Option<KeeperRef>)> {
    let (mut survivors, mut first_failure) = match survivors {
        Ok(survivors) => (survivors, None),
        Err(error) if error.code == "rtdb/journal-corrupted" => return Err(error),
        Err(error) => (Vec::new(), Some(error)),
    };
    let anchor = source.journal.anchor();
    let mut selected: Option<(RecoveryBackup, Option<KeeperRef>)> = None;
    for backup in portable {
        check_cut(&backup.cut, &backup.archive, anchor, source.stream)?;
        if backup.backup.source_basis().incarnation() != *source.database.as_bytes() {
            return Err(invalid_backup());
        }
        compare_prefix(highest, &backup.archive)?;
        if backup.cut.end() < lineage_floor {
            first_failure.get_or_insert_with(below_lineage_floor);
        } else if selected.as_ref().is_none_or(|(best, _)| backup.cut.end() > best.cut.end()) {
            match backup.backup.custody_keys.check_readable(backup.backup.custody_generation).await {
                Ok(()) => selected = Some((backup, None)),
                Err(error) => { first_failure.get_or_insert(error); }
            }
        }
    }

    survivors.sort_by_key(|survivor| std::cmp::Reverse(survivor.end()));
    for survivor in survivors {
        let cut = survivor.cut();
        let archive = match phase("fetch_salvage_proof", source.stream, source.journal.salvage_archive(&survivor)).await {
            Ok(archive) => Arc::new(archive),
            Err(error @ JournalError::Corrupted) => return Err(journal_error(error)),
            Err(error) => {
                first_failure.get_or_insert_with(|| journal_error(error));
                continue;
            }
        };
        match phase("verify_salvage_proof", source.stream, async { check_cut(&cut, &archive, anchor, source.stream) }).await {
            Ok(()) => (),
            Err(error) if error.code == "rtdb/recovery-source-conflict" => return Err(error),
            Err(error) => {
                first_failure.get_or_insert(error);
                continue;
            }
        }
        compare_prefix(highest, &archive)?;
        if cut.end() < lineage_floor {
            first_failure.get_or_insert_with(below_lineage_floor);
        } else if selected.as_ref().is_none_or(|(best, _)| cut.end() > best.cut.end()) {
            match SalvagedBackup::restore(source, &survivor, &archive, &cut, prepared).await {
                Ok(backup) => selected = Some((RecoveryBackup { backup, cut, archive }, Some(survivor.keeper()))),
                Err(error) if matches!(error.code.as_str(), "rtdb/salvage-records" | "rtdb/journal-corrupted") => return Err(error),
                Err(error) => { first_failure.get_or_insert(error); }
            }
        }
    }
    selected.ok_or_else(|| first_failure.unwrap_or_else(no_survivor))
}

fn compare_prefix(highest: &mut Option<Arc<HistoryArchive>>, archive: &Arc<HistoryArchive>) -> Result<()> {
    if let Some(prior) = highest.as_ref() {
        agree(prior, archive)?;
        if prior.end() >= archive.end() {
            return Ok(());
        }
    }
    *highest = Some(Arc::clone(archive));
    Ok(())
}

/// R1 and the archive that proves the records: the cut verifies against the
/// anchor, names the lost stream, and is the cut the archive stands on.
fn check_cut(cut: &AuthenticatedCut, archive: &HistoryArchive, anchor: &JournalTrustAnchor, stream: StreamId) -> Result<()> {
    let verified = cut.verify(anchor).is_ok() && archive.verify(anchor).is_ok();
    if !verified
        || cut.stream() != stream
        || cut.journal() != anchor.journal()
        || cut.end() == Lsn(0)
        || archive.cut().stream() != stream
        || archive.cut().end() != cut.end()
    {
        return Err(Anomaly::fault(
            "rtdb/salvage-cut",
            "The survivor's certified cut does not verify against the source anchor for the lost stream",
        ));
    }
    if !archive.cut().same_prefix(cut) {
        return Err(certified_prefix_conflict());
    }
    Ok(())
}

fn agree(ours: &HistoryArchive, theirs: &HistoryArchive) -> Result<()> {
    if ours.agrees_with(theirs) == Ok(true) {
        return Ok(());
    }
    Err(certified_prefix_conflict())
}

fn certified_prefix_conflict() -> Anomaly {
    Anomaly::fault(
        "rtdb/recovery-source-conflict",
        "Certified cuts disagree about their shared prefix",
    )
}

/// The survivor's retained records `[floor, cut]`, in order.
pub(super) struct Retained {
    pub(super) floor: Lsn,
    pub(super) records: Vec<(Lsn, Bytes)>,
}

/// Reads every retained record through `end` from one survivor. Salvage never
/// reads past its certified cut, so an uncertified tail is never here.
async fn read_retained(source: &SalvageSource<'_>, survivor: &Survivor) -> Result<Retained> {
    let end = survivor.end();
    let mut retained = Retained {
        floor: Lsn(0),
        records: Vec::new(),
    };
    let mut from = Lsn(1);
    while retained.records.last().is_none_or(|(at, _)| *at < end) {
        match source.journal.salvage_read(survivor, from, PAGE).await {
            Ok(page) => {
                retained.extend(page.floor, page.head, page.records, end)?;
                from = Lsn(retained.floor.0 + retained.records.len() as u64);
            }
            Err(JournalError::Trimmed { floor }) if retained.floor == Lsn(0) && floor > from => {
                if floor > end {
                    return Err(base_missing());
                }
                from = floor;
            }
            Err(error) => return Err(journal_error(error)),
        }
    }
    Ok(retained)
}

impl Retained {
    /// R3: appends one page, which must continue the records so far
    /// contiguously and stop at the cut.
    pub(super) fn extend(&mut self, floor: Lsn, head: Lsn, records: Vec<(Lsn, Bytes)>, end: Lsn) -> Result<()> {
        if self.floor == Lsn(0) {
            self.floor = floor;
        }
        let mut expected = Lsn(self.floor.0 + self.records.len() as u64);
        if head != end || floor != self.floor || floor == Lsn(0) || records.is_empty() {
            return Err(records_refused("The survivor served records that do not follow its certified cut"));
        }
        for (at, bytes) in records {
            if at != expected || at > end {
                return Err(records_refused(
                    "The survivor's records are not contiguous through its certified cut",
                ));
            }
            expected = Lsn(at.0 + 1);
            self.records.push((at, bytes));
        }
        Ok(())
    }

    /// R3: each record is the leaf the keepers signed at its position.
    pub(super) fn check_leaves(&self, archive: &HistoryArchive) -> Result<()> {
        for (at, bytes) in &self.records {
            let leaf = archive
                .leaf(*at)
                .map_err(|_| records_refused("The survivor's archive has no leaf for a record"))?;
            if leaf.at != *at || leaf.payload_sha256 != <[u8; 32]>::from(Sha256::digest(bytes)) {
                return Err(records_refused(format!(
                    "The record at position {} is not the one the keepers signed",
                    at.0
                )));
            }
        }
        Ok(())
    }

    /// The records as a read-only stream of the database, so replay finds the
    /// base and applies them as it does for any journal.
    pub(super) fn stream(self: &Arc<Self>, source: &SalvageSource<'_>) -> Stream {
        let mut stream = Stream::new(source.database, source.stream, self.clone(), source.kms.clone());
        stream.activation_scope = source.activation_scope;
        stream
    }

    fn last(&self) -> Lsn {
        Lsn(self.floor.0 - 1 + self.records.len() as u64)
    }

    /// R2: a floor above 1 has its base `B(F)` announced within the records,
    /// at or below the cut, and its manifest reads.
    async fn check_base(&self, stream: &Stream, store: &dyn ObjectStore) -> Result<()> {
        if self.floor == Lsn(1) {
            return Ok(());
        }
        for (at, bytes) in &self.records {
            if let Entry {
                record: Record::Checkpoint(Checkpoint { through, manifest, .. }),
                ..
            } = stream.decode_unproven(*at, bytes).await?
                && through + 1 == self.floor.0
            {
                return read_fresh_manifest(store, stream.kms.as_ref(), manifest)
                    .await
                    .map(drop)
                    .map_err(|error| {
                        Anomaly::new(
                            AnomalyCategory::Conflict,
                            "rtdb/salvage-base",
                            format!("The survivor's base manifest is not readable: {error}"),
                        )
                    });
            }
        }
        Err(base_missing())
    }
}

/// The survivor's records, read-only.
impl Journal for Retained {
    fn create(&self, _: Genesis) -> BoxFuture<'_, JournalResult<StreamId>> {
        Box::pin(async { Err(JournalError::Unavailable) })
    }

    fn seal(&self, _: StreamId, _: Epoch) -> BoxFuture<'_, JournalResult<Lsn>> {
        Box::pin(async { Err(JournalError::Unavailable) })
    }

    fn append(&self, _: StreamId, _: Epoch, _: Lsn, _: Vec<Bytes>) -> BoxFuture<'_, JournalResult<Lsn>> {
        Box::pin(async { Err(JournalError::Unavailable) })
    }

    fn read(&self, _: StreamId, from: Lsn, max: usize, _: Duration) -> BoxFuture<'_, JournalResult<Page>> {
        Box::pin(async move {
            if from < self.floor {
                return Err(JournalError::Trimmed { floor: self.floor });
            }
            let skip = usize::try_from(from.0 - self.floor.0).unwrap_or(usize::MAX).min(self.records.len());
            let records = self.records[skip..].iter().take(max).cloned().collect();
            Ok(Page { floor: self.floor, records, head: self.last() })
        })
    }

    fn head(&self, _: StreamId) -> BoxFuture<'_, JournalResult<Lsn>> {
        Box::pin(async { Ok(self.last()) })
    }

    fn trim(&self, _: StreamId, _: Epoch, _: Lsn) -> BoxFuture<'_, JournalResult<()>> {
        Box::pin(async { Err(JournalError::Unavailable) })
    }

    fn delete(&self, _: StreamId) -> BoxFuture<'_, JournalResult<()>> {
        Box::pin(async { Err(JournalError::Unavailable) })
    }
}

/// Names the salvaged cut as the manifest digest names a portable backup, so a
/// retry of the same cut installs the same backup.
fn salvage_digest(stream: StreamId, cut: &AuthenticatedCut) -> [u8; 32] {
    Sha256::new()
        .chain_update(SALVAGE_DIGEST)
        .chain_update(stream.0.to_be_bytes())
        .chain_update(cut.end().0.to_be_bytes())
        .chain_update(cut.root())
        .finalize()
        .into()
}

fn base_missing() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb/salvage-base",
        "The survivor's floor base is not announced at or below its certified cut",
    )
}

fn records_refused(detail: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb/salvage-records", format!("The survivor's records are refused: {detail}"))
}

fn unreplayable(error: &Anomaly) -> Anomaly {
    Anomaly::fault(
        "rtdb/salvage-records",
        format!(
            "The survivor's records do not replay to its cut: {} ({})",
            error.code,
            error.message.as_deref().unwrap_or("")
        ),
    )
}

fn no_survivor() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb/salvage-no-survivor",
        "No keeper holds a certified cut of the lost stream",
    )
}

fn below_lineage_floor() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb/lineage-floor",
        "The survivor's certified cut ends before the lineage floor already published for this incarnation. Restore a backup through the floor.",
    )
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, net::IpAddr, ops::Range, path::Path, sync::Mutex};

    use rtdb_crypt::{FileKms, LocalKms};
    use rtdb_format::journal::{ObjectId, ObjectKind};
    use rtdb_store::{MemoryStore, ObjectKey};
    use rtdb_stream_journal::{Identity, InvalidProof, reference::MemoryJournal, testing::{self, Cluster, Options}};
    use rtdb_tx::transact::{Cell, Op, Row, Transact, Window};
    use rtdb_types::{EntityId, StructFields, TableRef, Timestamp, Value, rtdb_v1::MAIN_BRANCH};
    use tempfile::TempDir;

    use super::*;
    use crate::journal::{TimedOriginal, TimedOriginalProof};
    use crate::multi::{MultiDatabase, MultiOptions};

    const WRITER: &str = "urn:logkeeper:client:app";
    const DATABASE: Uuid = Uuid::from_u128(0x1234_5678_9abc_def0_1234_5678_9abc_def0);

    #[derive(Default)]
    struct ObservedStore {
        store: MemoryStore,
        full_reads: Mutex<Vec<ObjectKey>>,
    }

    impl ObservedStore {
        fn full_reads_of(&self, id: ObjectId) -> usize {
            let key = ObjectKey::new(id.to_string()).unwrap();
            self.full_reads.lock().unwrap().iter().filter(|read| **read == key).count()
        }
    }

    #[async_trait::async_trait]
    impl rtdb_store::ObjectStore for ObservedStore {
        async fn head(&self, key: &ObjectKey) -> rtdb_storage::Result<rtdb_store::StoredObject> {
            self.store.head(key).await
        }
        async fn get(&self, key: &ObjectKey) -> rtdb_storage::Result<Bytes> {
            self.full_reads.lock().unwrap().push(key.clone());
            self.store.get(key).await
        }
        async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> rtdb_storage::Result<Bytes> {
            self.store.get_range(key, range).await
        }
        async fn put(&self, key: &ObjectKey, bytes: Bytes) -> rtdb_storage::Result<()> {
            self.store.put(key, bytes).await
        }
        async fn put_file(&self, key: &ObjectKey, source: &Path) -> rtdb_storage::Result<()> {
            self.store.put_file(key, source).await
        }
        async fn list(&self, directory: Option<&ObjectKey>) -> rtdb_storage::Result<Vec<rtdb_store::StoredObject>> {
            self.store.list(directory).await
        }
        async fn delete(&self, key: &ObjectKey) -> rtdb_storage::Result<()> {
            self.store.delete(key).await
        }
    }

    fn live(n: u8) -> BTreeSet<IpAddr> {
        BTreeSet::from([IpAddr::from([192, 0, 2, n])])
    }

    fn put(key: u8, id: i64, text: &str) -> Transact {
        Transact {
            custody_request_digest: None,
            request_memory: None,
            key: vec![key; 16],
            require: vec![],
            window: Window::default(),
            guards: vec![],
            ops: vec![Op::Put {
                branch: MAIN_BRANCH.into(),
                table: TableRef::new("public", "docs"),
                rows: vec![Row {
                    id: EntityId::Integer(id),
                    valid: None,
                    custody_group: None,
                    protected_columns: Vec::new(),
                    custody_payload: None,
                    cells: StructFields::from([("text".into(), Cell::Value(Value::Utf8(text.into())))]),
                }],
                if_absent: false,
            }],
            otherwise: vec![],
            requires: vec![],
        }
    }

    fn options(database: Uuid, stream: StreamId, node: u8) -> MultiOptions {
        MultiOptions {
            database,
            stream,
            node: IpAddr::from([192, 0, 2, node]),
            lease_micros: 100,
            drift_micros: 5,
        }
    }

    fn keys(directory: &TempDir, name: &str) -> Arc<FileKms> {
        let path = directory.path().join(name);
        FileKms::create_directory(&path).unwrap();
        Arc::new(FileKms::open(&path, || 10).unwrap())
    }

    /// Waits until every keeper stores a certified cut at `size`.
    async fn certified(journal: &StreamJournal, stream: StreamId, size: Lsn) {
        for _ in 0..400 {
            if let Ok(survivors) = journal.survivors(stream).await
                && survivors.len() == 3
                && survivors.iter().all(|survivor| survivor.end() == size)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("the keepers never stored a certified head at {}", size.0);
    }

    /// A database that wrote four transactions with a checkpoint between the
    /// second and third, then lost two of its three keepers after two
    /// uncertified records.
    struct Lost {
        cluster: Cluster,
        journal: StreamJournal,
        stream: StreamId,
        vault: TempDir,
        kms: Arc<FileKms>,
        store: Arc<MemoryStore>,
        head: Lsn,
        base: ObjectId,
    }

    impl Lost {
        async fn new() -> Self {
            let mut cluster = Cluster::in_memory(Options::new([WRITER])).await.unwrap();
            let journal = StreamJournal::for_cluster(&cluster, WRITER).unwrap();
            let stream = journal.create(testing::genesis(&cluster, 1)).await.unwrap();
            let vault = tempfile::tempdir().unwrap();
            let kms = keys(&vault, "source");
            let store = Arc::new(MemoryStore::default());
            let mut writer = MultiDatabase::new(
                options(DATABASE, stream, 1),
                Arc::new(journal.clone()),
                store.clone(),
                kms.clone(),
                Arc::new(|| Timestamp(10)),
            )
            .unwrap();
            writer.create().await.unwrap();
            writer.tick(&live(1)).await.unwrap();
            writer.transact(&put(1, 1, "one")).await.unwrap();
            writer.transact(&put(2, 2, "two")).await.unwrap();
            let base = writer.checkpoint(Vec::new()).await.unwrap();
            writer.transact(&put(3, 3, "three")).await.unwrap();
            writer.transact(&put(4, 4, "four")).await.unwrap();
            let head = writer.stream.head().await.unwrap();
            certified(&journal, stream, head).await;
            assert!(cluster.uncertified_tail(testing::StreamId(stream.0), 2).await.unwrap().0 > head.0);
            let keepers = cluster.keepers();
            cluster.lose(&keepers[1..]).await.unwrap();
            Self {
                cluster,
                journal,
                stream,
                vault,
                kms,
                store,
                head,
                base,
            }
        }

        fn source(&self) -> SalvageSource<'_> {
            SalvageSource {
                journal: &self.journal,
                stream: self.stream,
                database: DATABASE,
                activation_scope: None,
                kms: self.kms.clone(),
                store: self.store.as_ref(),
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_survivor_installs_through_its_certified_cut_and_excludes_the_uncertified_tail() {
        let lost = Lost::new().await;
        let salvaged = SalvagedBackup::collect(&lost.source(), Lsn(0)).await.unwrap();
        assert_eq!(salvaged.cut().end(), lost.head, "the two uncertified records stay out");
        salvaged.cut().verify(lost.journal.anchor()).unwrap();
        let backup = salvaged.into_backup();
        assert_eq!(backup.source_lsn(), lost.head);
        assert_eq!(backup.source_receipt(&[4; 16]).await.unwrap().replayed, true);
        assert_eq!(backup.source_receipt(&[1; 16]).await.unwrap().replayed, true);
        assert_eq!(backup.source_receipt(&[5; 16]).await.unwrap_err().code, "rtdb/unknown-transaction");

        // It installs as a portable backup does: a fresh stream with the rows.
        let destination = Uuid::from_u128(999);
        let successor_kms = keys(&lost.vault, "destination");
        let destination_cluster = Cluster::in_memory(Options::new([WRITER])).await.unwrap();
        let journal = Arc::new(StreamJournal::for_cluster(&destination_cluster, WRITER).unwrap());
        let stream = journal.create(testing::genesis(&destination_cluster, 2)).await.unwrap();
        let mut successor = MultiDatabase::new(
            options(destination, stream, 2),
            journal.clone(),
            Arc::new(MemoryStore::default()),
            successor_kms,
            Arc::new(|| Timestamp(10)),
        ).unwrap().with_history_journal(journal);
        successor.create().await.unwrap();
        successor.tick(&live(2)).await.unwrap();
        let installed = successor.install_portable_backup(backup).await.unwrap();
        assert_eq!(installed.source_lsn(), lost.head);
        assert_eq!(successor.transact(&put(4, 4, "four")).await.unwrap().replayed, true);
        let fresh = successor.transact(&put(5, 5, "five")).await.unwrap();
        assert!(!fresh.replayed && fresh.basis > installed.destination_basis());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn chooses_the_greatest_restorable_survivor_cut() {
        const READER: &str = "urn:logkeeper:client:salvage-reader";
        let cluster = Cluster::in_memory(Options::new([WRITER, READER])).await.unwrap();
        let journal = StreamJournal::for_cluster(&cluster, WRITER).unwrap();
        let reader = StreamJournal::for_cluster(&cluster, READER).unwrap();
        let stream = journal.create(testing::genesis(&cluster, 1)).await.unwrap();
        let directory = tempfile::tempdir().unwrap();
        let kms = keys(&directory, "source");
        let store = Arc::new(MemoryStore::default());
        let mut writer = MultiDatabase::new(
            options(DATABASE, stream, 1),
            Arc::new(journal.clone()),
            store.clone(),
            kms.clone(),
            Arc::new(|| Timestamp(10)),
        ).unwrap().with_history_journal(Arc::new(journal.clone()));
        writer.create().await.unwrap();
        writer.tick(&live(1)).await.unwrap();
        writer.transact(&put(1, 1, "one")).await.unwrap();
        writer.checkpoint(Vec::new()).await.unwrap();
        let earlier = writer.stream.head().await.unwrap();
        certified(&reader, stream, earlier).await;
        let observed_earlier = reader.survivors(stream).await.unwrap();

        cluster.partition(WRITER, cluster.keepers()[0]);
        writer.transact(&put(2, 2, "two")).await.unwrap();
        let later_base = writer.checkpoint(Vec::new()).await.unwrap();
        let later = writer.stream.head().await.unwrap();
        let portable = writer.portable_backup().await.unwrap().into_bytes();
        let survivors = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let survivors = reader.survivors(stream).await.unwrap();
                if survivors.len() == 3
                    && survivors.iter().filter(|survivor| survivor.end() == later).count() == 2
                    && survivors.iter().any(|survivor| survivor.end() == earlier)
                {
                    break survivors;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }).await.unwrap();
        let source = SalvageSource { journal: &reader, stream, database: DATABASE, activation_scope: None,
            kms, store: store.as_ref() };
        let recovered = SalvagedBackup::collect_survivors(&source, earlier, survivors.clone(), &mut SalvageEvidence::default()).await.unwrap();
        assert_eq!(recovered.cut().end(), later);
        let advanced = survivors.iter().find(|survivor| survivor.end() == later).unwrap().keeper();
        let pinned = observed_earlier.into_iter().find(|survivor| survivor.keeper() == advanced).unwrap();
        let archive = reader.salvage_archive(&pinned).await.unwrap();
        assert_eq!(archive.end(), earlier);
        assert!(archive.cut().same_prefix(&pinned.cut()));

        store.delete(&ObjectKey::new(later_base.to_string()).unwrap()).await.unwrap();
        let recovered = SalvagedBackup::collect_survivors(&source, earlier, survivors.clone(), &mut SalvageEvidence::default()).await.unwrap();
        assert_eq!(recovered.cut().end(), earlier);
        let mut evidence = SalvageEvidence::default();
        assert!(
            SalvagedBackup::collect_survivors(&source, later, survivors, &mut evidence).await.is_err(),
            "the older complete checkpoint cannot satisfy the newer lineage floor",
        );
        assert_eq!(evidence.highest.as_ref().unwrap().end(), later);

        let mut altered = portable.clone();
        *altered.last_mut().unwrap() ^= 1;
        assert!(PortableBackup::verify_history(&altered, &source).await.is_err());
        let foreign = SalvageSource { stream: StreamId(stream.0 + 1), kms: Arc::clone(&source.kms), ..source };
        assert!(PortableBackup::verify_history(&portable, &foreign).await.is_err());
        let wrong_incarnation = SalvageSource { database: Uuid::new_v4(), kms: Arc::clone(&source.kms), ..source };
        let recovered = PortableBackup::verify_history(&portable, &source).await.unwrap();
        assert!(RecoveryBackup::select(&wrong_incarnation, earlier, vec![recovered]).await.is_err());
        let newer_backup = PortableBackup::verify_history(&portable, &source).await.unwrap();
        let expected_digest = newer_backup.backup.manifest_sha256();
        let recovered = RecoveryBackup::select(&source, earlier, vec![newer_backup]).await.unwrap();
        assert_eq!(recovered.cut().end(), later);
        let verified = recovered.into_backup();
        assert_eq!(verified.manifest_sha256(), expected_digest);
        assert_eq!(verified.source_lsn(), later);
        assert!(verified.source_receipt(&[2; 16]).await.unwrap().replayed);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_retry_names_the_same_backup() {
        let lost = Lost::new().await;
        let first = SalvagedBackup::collect(&lost.source(), lost.head).await.unwrap().into_backup();
        let retry = SalvagedBackup::collect(&lost.source(), Lsn(0)).await.unwrap().into_backup();
        assert_eq!(first.manifest_sha256(), retry.manifest_sha256());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn selected_salvage_reopens_as_one_exact_portable_package() {
        let lost = Lost::new().await;
        let source = lost.source();
        let selected = RecoveryBackup::select(&source, lost.head, Vec::new()).await.unwrap();
        let package = selected.portable_package().await.unwrap().into_bytes();
        let application = rtdb_lineage::ApplicationStream { stream: source.stream, anchor: source.journal.anchor() };

        let reopened = PortableBackup::verify_history_for(&package, source.database, application, source.kms.clone()).await.unwrap();
        let digest: [u8; 32] = Sha256::digest(&package).into();
        assert_eq!(reopened.manifest_sha256(), digest);
        assert_eq!(reopened.cut(), selected.cut());
        assert_eq!(reopened.into_backup().source_lsn(), lost.head);
        assert!(PortableBackup::verify_history_for(&package, Uuid::new_v4(), application, source.kms.clone()).await.is_err());
        for version in 1..=4 {
            let mut retired = package.clone();
            retired[..7].copy_from_slice(b"RTDBBKP");
            retired[7] = version;
            assert!(PortableBackup::history_archive(&retired, application).is_err());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn prepared_replay_honors_the_sealed_tail_and_retained_floor() {
        use super::super::{PreparedBackupFiles, PreparedDelta};
        use crate::multi::{Role, WritePipeline};
        use rtdb_tx::transact::{Guard, Outcome, Version};
        use rtdb_types::{MemoryBudget, rtdb_v1::{At, Basis}};
        use tokio::sync::Mutex;

        let mut sizes = Vec::new();
        for (trim, large) in [(false, false), (false, true), (true, false)] {
            let mut cluster = Cluster::in_memory(Options::new([WRITER])).await.unwrap();
            let journal = Arc::new(StreamJournal::for_cluster(&cluster, WRITER).unwrap());
            let stream = journal.create(testing::genesis(&cluster, 1)).await.unwrap();
            let vault = tempfile::tempdir().unwrap();
            let source_keys = keys(&vault, "source");
            let destination_keys = keys(&vault, "destination");
            let source_store = Arc::new(MemoryStore::default());
            let destination_store = Arc::new(ObservedStore::default());
            let prepared_store: Arc<dyn ObjectStore> = destination_store.clone();
            let source = SalvageSource {
                journal: &journal, stream, database: DATABASE, activation_scope: None,
                kms: source_keys.clone(), store: source_store.as_ref(),
            };
            let generation = Generation { database: Uuid::new_v4(), number: 1 };
            let destination_cluster = Cluster::in_memory(Options::new([WRITER])).await.unwrap();
            let destination_journal = Arc::new(StreamJournal::for_cluster(&destination_cluster, WRITER).unwrap());
            let destination_stream = destination_journal.create(testing::genesis(&destination_cluster, 2)).await.unwrap();
            let open_destination = || MultiDatabase::new(options(generation.database, destination_stream, 2),
                destination_journal.clone(), destination_store.clone(), destination_keys.clone(),
                Arc::new(|| Timestamp(10))).unwrap().with_history_journal(destination_journal.clone());
            let mut destination = open_destination().with_staged_prepared_restore();
            destination.create().await.unwrap();
            destination.tick(&live(2)).await.unwrap();
            let prepared = PreparedBackupFiles {
                store: &prepared_store, keys: destination_keys.clone(), generation, checkpoints: None,
            };
            let binding = [7; 32];
            let mut writer = MultiDatabase::new(options(DATABASE, stream, 1), journal.clone(), source_store.clone(),
                source_keys, Arc::new(|| Timestamp(10))).unwrap().with_history_journal(journal.clone());
            writer.create().await.unwrap();
            writer.tick(&live(1)).await.unwrap();
            let first_value = if large { "x".repeat(1 << 16) } else { "one".into() };
            let mut first = writer.transact(&put(1, 1, &first_value)).await.unwrap();
            let base_head = journal.head(stream).await.unwrap();
            certified(&journal, stream, base_head).await;
            let portable = writer.portable_backup().await.unwrap().into_bytes();
            let base = PortableBackup::verify_history(&portable, &source).await.unwrap();
            let staged = destination.prepare_replay_base(&base, &source, binding).await.unwrap().unwrap();
            assert!(prepared.replay_base_details([8; 32], &staged).await.is_err());
            let (base_cut, base_id, base_bytes) = prepared.replay_base_details(binding, &staged).await.unwrap();
            assert_eq!(base_cut, signed_cut(base.cut()));
            let replacement = destination.prepare_replay_base(&base, &source, binding).await.unwrap().unwrap();
            assert_ne!(replacement, staged);

            let mut second = writer.transact(&put(2, 2, "two")).await.unwrap();
            if trim { writer.checkpoint(Vec::new()).await.unwrap(); }
            writer.shutdown_writer().await.unwrap();
            let cut = journal.close(stream).await.unwrap();
            let final_cut = signed_cut(&cut);
            let mut unrelated = final_cut;
            unrelated.root[0] ^= 1;
            let metadata = b"the exact staged provider version";
            if trim {
                assert!(prepared.replay_sealed_tail(binding, &staged, &source, final_cut, metadata).await.unwrap().is_none());
                continue;
            }
            assert!(prepared.replay_sealed_tail(binding, &staged, &source, unrelated, metadata).await.is_err());
            let budget = PreparedDelta { records: final_cut.through.0 - base_cut.through.0, bytes: 8 << 20, objects: 0 };
            let (package, installed, usage) = prepared.replay_bounded_tail(binding, &staged, &source, final_cut, metadata, Some(budget), None)
                .await.unwrap().unwrap();
            assert_eq!(usage.records, budget.records);
            assert_eq!(usage.objects, 0);
            let low_records = PreparedDelta { records: usage.records - 1, ..usage };
            let low_bytes = PreparedDelta { bytes: usage.bytes - 1, ..usage };
            for insufficient in [low_records, low_bytes] {
                assert!(prepared.replay_bounded_tail(binding, &staged, &source, final_cut, metadata, Some(insufficient), None)
                    .await.unwrap().is_none());
            }
            assert!(installed.cut().same_prefix(&cut));
            let package = package.into_bytes();
            let application = rtdb_lineage::ApplicationStream { stream, anchor: journal.anchor() };
            let keepers = cluster.keepers();
            cluster.lose(&keepers[1..]).await.unwrap();
            assert!(PortableBackup::verify_history_for(&package, DATABASE, application, source.kms.clone()).await.is_err());
            assert!(prepared.open_sealed_tail(binding, &staged, application, &package, b"a replacement version", None).await.is_err());
            assert!(prepared.open_sealed_tail(binding, &replacement, application, &package, metadata, None).await.is_err());
            let original = Generation { database: DATABASE, number: 1 };
            source.kms.retire(original, 10).await.unwrap();
            source.kms.destroy(original).await.unwrap();
            let exact = prepared.open_sealed_tail(binding, &staged, application, &package, metadata, None).await.unwrap().into_backup();
            assert_eq!(exact.source_lsn(), cut.end());
            first.replayed = true;
            second.replayed = true;
            assert_eq!(exact.source_receipt(&[1; 16]).await.unwrap(), first);
            assert_eq!(exact.source_receipt(&[2; 16]).await.unwrap(), second);

            let reads_before_install = destination_store.full_reads_of(base_id);
            let installed = destination.install_portable_backup_holding_journal(exact, Uuid::from_u128(17)).await.unwrap();
            assert_eq!(destination_store.full_reads_of(base_id), reads_before_install);
            let checkpoint = destination.installed_backup_checkpoint().unwrap().manifest;
            let root = rtdb_store::read_manifest(destination_store.as_ref(), destination_keys.as_ref(), checkpoint).await.unwrap();
            let recovery_base = root.contents().recovery_base.as_ref().unwrap();
            assert_eq!(recovery_base.object, base_id);
            let restore = super::super::PreparedRestore::decode(&recovery_base.replay, base_id, root.generation).unwrap();
            let source_cut = destination.state().coordinates.origin.unwrap().backup.unwrap();
            let limited = restore.project(prepared_store.clone(), destination_keys.as_ref(), root.generation, source_cut,
                &MemoryBudget::new(128 << 10)).await.unwrap();
            assert!(limited.runs.is_none());
            assert_eq!(limited.transactions.index().head().basis, installed.destination_basis());
            let root_bytes = destination_store.head_fresh(&rtdb_store::ObjectKey::new(checkpoint.to_string()).unwrap()).await.unwrap().size;
            sizes.push((base_bytes, package.len(), root_bytes));
            destination.shutdown_writer().await.unwrap();
            drop(destination);

            let reads_before_cold = destination_store.full_reads_of(base_id);
            let memory = MemoryBudget::new(32 << 20);
            let mut cold = open_destination().with_sql_checkpoints(memory.clone());
            assert!(matches!(cold.tick(&live(2)).await.unwrap(), Role::Writer(_)));
            let prepared_basis = Basis::new(*generation.database.as_bytes(), first.basis.position());
            let (_, _, historical, _) = cold.cold_sql_snapshot(At::Exactly(prepared_basis), Timestamp(10), &memory).await.unwrap().unwrap();
            assert_eq!(historical.basis, prepared_basis);
            assert_eq!(cold.cold_sql_snapshot(At::Latest, Timestamp(10), &memory).await.unwrap().unwrap().2.basis, installed.destination_basis());
            let database = Arc::new(Mutex::new(cold));
            let writes = WritePipeline::start(database.clone());
            let archived = writes.tx_status(&[1; 16]).await.unwrap();
            assert_eq!(archived.basis.position(), first.basis.position());
            assert_eq!(archived.basis.incarnation(), *generation.database.as_bytes());
            assert_eq!(archived.system_time, first.system_time);
            assert_eq!(writes.transact(put(1, 1, &first_value)).await.unwrap(), archived);
            assert!(writes.transact(put(2, 2, "two")).await.unwrap().replayed);
            let mut third = put(3, 3, "three");
            third.requires.push(Guard::Version {
                branch: MAIN_BRANCH.into(), table: TableRef::new("public", "docs"), id: EntityId::Integer(1),
                valid_at: None, expect: Version::Written(archived.basis),
            });
            let new = writes.transact(third).await.unwrap();
            assert_eq!(new.outcome, Outcome::Then);
            assert!(new.basis.position() > installed.destination_basis().position());
            assert_eq!(database.lock().await.cold_sql_snapshot(At::Latest, Timestamp(10), &memory).await.unwrap().unwrap().2.basis, new.basis);
            assert!(database.lock().await.needs_cold_recovery());
            assert_eq!(destination_store.full_reads_of(base_id), reads_before_cold);
            writes.prepare_state().await.unwrap();
            assert_eq!(destination_store.full_reads_of(base_id) - reads_before_cold, 1);
            assert!(!database.lock().await.needs_cold_recovery());
            assert_eq!(writes.tx_status(&[1; 16]).await.unwrap(), archived);
            assert_eq!(writes.tx_status(&[3; 16]).await.unwrap().basis, new.basis);
            writes.shutdown().await.unwrap();

            let mut reopened = open_destination();
            let reads_before_reopen = destination_store.full_reads_of(base_id);
            assert_eq!(reopened.installed_backup().await.unwrap(), Some(installed));
            let state = reopened.state();
            let closure = state.reachability(&reopened.stream, destination_store.as_ref(), state.epoch).await.unwrap();
            assert!(closure.contains(base_id));
            assert!(!closure.files().any(|id| id == base_id));
            assert_eq!(destination_store.full_reads_of(base_id) - reads_before_reopen, 1);
        }
        let [(small_base, small_tail, small_root), (large_base, large_tail, large_root)] = sizes.as_slice() else {
            panic!("expected both prepared cuts");
        };
        assert!(*large_base > *small_base, "{sizes:?}");
        assert_eq!(large_tail, small_tail, "{sizes:?}");
        assert!(small_root.abs_diff(*large_root) < 8192 && *large_root < 64 << 10, "{sizes:?}");
        eprintln!("Prepared base, sealed tail and installed restore root bytes: {sizes:?}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_cut_below_the_lineage_floor_is_refused() {
        let lost = Lost::new().await;
        let error = SalvagedBackup::collect(&lost.source(), Lsn(lost.head.0 + 1)).await.err().unwrap();
        assert_eq!(error.code, "rtdb/lineage-floor");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_forged_certified_head_leaves_no_survivor() {
        let mut lost = Lost::new().await;
        let keeper = lost.cluster.keepers()[0];
        lost.cluster.forge_certified_head(keeper, testing::StreamId(lost.stream.0)).await.unwrap();
        let error = SalvagedBackup::collect(&lost.source(), Lsn(0)).await.err().unwrap();
        assert_eq!(error.code, "rtdb/salvage-no-survivor");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_cut_of_another_anchor_or_stream_is_refused() {
        let lost = Lost::new().await;
        let survivor = lost.journal.survivors(lost.stream).await.unwrap().remove(0);
        let archive = lost.journal.salvage_archive(&survivor).await.unwrap();
        let cut = survivor.cut();
        let anchor = lost.journal.anchor();
        check_cut(&cut, &archive, anchor, lost.stream).unwrap();
        let foreign = testing::foreign_anchor(&lost.cluster);
        assert_eq!(
            check_cut(&cut, &archive, &foreign, lost.stream).unwrap_err().code,
            "rtdb/salvage-cut"
        );
        let other = StreamId(lost.stream.0 + 1);
        assert_eq!(
            check_cut(&cut, &archive, anchor, other).unwrap_err().code,
            "rtdb/salvage-cut"
        );
        // A cut that a stronger archive does not stand on is refused too.
        assert_eq!(archive.leaf(Lsn(lost.head.0 + 1)), Err(InvalidProof));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_base_manifest_that_does_not_read_is_refused() {
        let lost = Lost::new().await;
        lost.store.delete(&ObjectKey::new(lost.base.to_string()).unwrap()).await.unwrap();
        let error = SalvagedBackup::collect(&lost.source(), Lsn(0)).await.err().unwrap();
        assert_eq!(error.code, "rtdb/salvage-base");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_record_that_is_not_its_leaf_is_caught() {
        let lost = Lost::new().await;
        let survivor = lost.journal.survivors(lost.stream).await.unwrap().remove(0);
        let archive = lost.journal.salvage_archive(&survivor).await.unwrap();
        let mut retained = read_retained(&lost.source(), &survivor).await.unwrap();
        assert!(retained.floor > Lsn(1), "the checkpoint trimmed the journal");
        retained.check_leaves(&archive).unwrap();
        let (at, bytes) = retained.records.last().unwrap().clone();
        let mut changed = bytes.to_vec();
        changed[0] ^= 1;
        retained.records.last_mut().unwrap().1 = Bytes::from(changed);
        let error = retained.check_leaves(&archive).unwrap_err();
        assert_eq!(error.code, "rtdb/salvage-records");
        assert!(error.message.unwrap().contains(&format!("position {}", at.0)));
    }

    #[test]
    fn records_must_continue_each_other_through_the_cut() {
        let record = |at: u64| (Lsn(at), Bytes::from(vec![at as u8]));
        let mut retained = Retained {
            floor: Lsn(0),
            records: Vec::new(),
        };
        retained.extend(Lsn(3), Lsn(6), vec![record(3), record(4)], Lsn(6)).unwrap();
        // A gap, a page past the cut, a moved floor, a head that is not the cut and an empty page.
        for (floor, head, records) in [
            (Lsn(3), Lsn(6), vec![record(6)]),
            (Lsn(3), Lsn(6), vec![record(5), record(7)]),
            (Lsn(2), Lsn(6), vec![record(5)]),
            (Lsn(3), Lsn(7), vec![record(5)]),
            (Lsn(3), Lsn(6), vec![]),
        ] {
            let mut copy = Retained {
                floor: retained.floor,
                records: retained.records.clone(),
            };
            assert_eq!(copy.extend(floor, head, records, Lsn(6)).unwrap_err().code, "rtdb/salvage-records");
        }
        retained.extend(Lsn(3), Lsn(6), vec![record(5), record(6)], Lsn(6)).unwrap();
        assert_eq!(retained.last(), Lsn(6));
    }

    #[tokio::test]
    async fn a_floor_without_its_base_at_or_below_the_cut_is_refused() {
        let kms = Arc::new(LocalKms::new(|| 10));
        kms.create(Generation {
            database: DATABASE,
            number: 1,
        })
        .await
        .unwrap();
        let stream = Stream::new(
            DATABASE,
            StreamId(1),
            Arc::new(MemoryJournal::default().handle(Identity::from_static(WRITER))),
            kms,
        );
        let lease = |at: u64| Entry {
            epoch: Epoch(1),
            generation: 1,
            record: Record::Lease { until: at as i64 },
        };
        let mut records = Vec::new();
        for at in 3..=5 {
            records.push((Lsn(at), stream.encode(Lsn(at), &lease(at)).await.unwrap()));
        }
        // The checkpoint of the cut before the floor is announced after the cut.
        let retained = Retained { floor: Lsn(3), records };
        let store = MemoryStore::default();
        let error = retained.check_base(&stream, &store).await.unwrap_err();
        assert_eq!(error.code, "rtdb/salvage-base");
        // The floor and the cut may meet at the base itself.
        let manifest = ObjectId {
            database: DATABASE,
            kind: ObjectKind::Manifest,
            epoch: 1,
            seq: 1,
            digest: [0; 32],
        };
        let base = Entry {
            epoch: Epoch(1),
            generation: 1,
            record: Record::Checkpoint(Checkpoint {
                manifest,
                through: 2,
                key_generation: 1,
                restore: false,
                recovery_operation: None,
            }),
        };
        let retained = Retained {
            floor: Lsn(3),
            records: vec![(Lsn(3), stream.encode(Lsn(3), &base).await.unwrap())],
        };
        let error = retained.check_base(&stream, &store).await.unwrap_err();
        assert!(
            error.message.unwrap().contains("not readable"),
            "the base is found, and only its manifest is missing"
        );
        // A journal that starts at 1 needs no base.
        Retained {
            floor: Lsn(1),
            records: Vec::new(),
        }
        .check_base(&stream, &store)
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn certified_history_requires_the_same_stream_and_prefix() {
        let cluster = Cluster::in_memory(Options::new([WRITER])).await.unwrap();
        let journal = StreamJournal::for_cluster(&cluster, WRITER).unwrap();
        let append = |nonce: u128, texts: [&'static str; 3]| {
            let (cluster, journal) = (&cluster, &journal);
            async move {
                let stream = journal.create(testing::genesis(&cluster, nonce)).await.unwrap();
                assert_eq!(journal.seal(stream, Epoch(1)).await, Ok(Lsn(0)));
                for (at, text) in texts.into_iter().enumerate() {
                    assert_eq!(
                        journal.append(stream, Epoch(1), Lsn(at as u64 + 1), vec![Bytes::from(text)]).await,
                        Ok(Lsn(at as u64 + 1))
                    );
                }
                stream
            }
        };
        let stream = append(1, ["a", "b", "c"]).await;
        let earlier = journal.archive(stream, Lsn(2)).await.unwrap();
        let later = journal.archive(stream, Lsn(3)).await.unwrap();
        agree(&earlier, &later).unwrap();
        agree(&later, &earlier).unwrap();
        let foreign = append(2, ["a", "b", "c"]).await;
        let foreign = journal.archive(foreign, Lsn(3)).await.unwrap();
        let evidence = SalvageEvidence { highest: Some(Arc::new(later)) };
        evidence.require_agreement(&earlier).unwrap();
        assert_eq!(evidence.require_agreement(&foreign).unwrap_err().code, "rtdb/recovery-source-conflict");
    }

    #[tokio::test]
    async fn archived_timing_binds_the_original_epoch_and_sealed_bytes() {
        let cluster = Cluster::in_memory(Options::new([WRITER]).timed()).await.unwrap();
        let journal = StreamJournal::for_cluster(&cluster, WRITER).unwrap();
        let stream = journal.create(testing::genesis(&cluster, 1)).await.unwrap();
        journal.seal(stream, Epoch(1)).await.unwrap();
        let payload = Bytes::from_static(b"exact sealed timed record");
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
        let cutoff = rtdb_types::TimedJournalCutoff::new(
            rtdb_types::Timestamp(i64::try_from(now.as_micros()).unwrap() + 5_000_000),
            cluster.receiver_certificate_sha256().unwrap(),
        ).unwrap();
        let original = TimedOriginal {
            stream, epoch: Epoch(1), at: Lsn(1), payload_sha256: Sha256::digest(&payload).into(), cutoff,
        };
        journal.append_timed_original(rtdb_stream_journal::history::TimedOriginal {
            stream, epoch: original.epoch, at: original.at, payload_sha256: original.payload_sha256,
            exclusive_cutoff_micros: cutoff.before().0, receiver_certificate_sha256: cutoff.certificate_sha256(),
        }, payload).await.unwrap();
        let archive = journal.archive(stream, original.at).await.unwrap();
        archive.verify(journal.anchor()).unwrap();
        assert!(TimedOriginalProof::from_archive(&archive, original).is_ok());
        assert_eq!(TimedOriginalProof::from_archive(&archive, TimedOriginal { epoch: Epoch(2), ..original }),
            Err(JournalError::Corrupted));
        assert_eq!(TimedOriginalProof::from_archive(&archive, TimedOriginal { payload_sha256: [7; 32], ..original }),
            Err(JournalError::Corrupted));
    }
}
