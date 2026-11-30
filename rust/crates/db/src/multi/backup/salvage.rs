//! A backup salvaged from the survivor of a lost ensemble (S2, section 4.8).
//!
//! After a quorum loss one keeper still holds the newest certified head it
//! saw, its records through that cut `S`, and the signed leaves of every
//! record. `SalvagedBackup::collect` turns that survivor into the same
//! [`VerifiedBackup`] a portable backup yields: the base checkpoint `B(F)` of
//! its floor plus the records `[F, S]`, replayed to `S`. Salvage is usable
//! only when R1–R5 hold, and each one fails closed, because the caller then
//! falls back to the newest backup and never installs an unverified cut:
//!
//! - R1: the cut and its archive verify against the source anchor and name the
//!   predecessor stream.
//! - R2: the floor's base is announced at or below `S`, and its manifest reads.
//! - R3: the records are contiguous through `S`, and each one's SHA-256 is the
//!   leaf it was signed as.
//! - R4: `S` is at or above the published lineage floor.
//! - R5: no other reachable keeper reports a different record at or below `S`.

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use legacy_journal::{BoxFuture, Epoch, Journal, JournalError, Lsn, Page, StreamId, legacy_error};
use rtdb_crypt::{Generation, Kms};
use rtdb_format::journal::{Checkpoint, Record};
use rtdb_store::{ObjectStore, read_file_bounded, read_fresh_manifest};
use rtdb_stream_journal::{
    AuthenticatedCut, HistoryArchive, JournalError as ContractError, JournalTrustAnchor, KeeperRef, StreamJournal, Survivor,
};
use rtdb_tx::transact::TransactState;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{
    ArchivedFiles, BackupAuthentication, BackupSource, HEADER_BYTES, PortableBackup, VerifiedBackup, backup_dependencies, backup_too_large,
    files, invalid_backup, read_relocation_index, relocation_ids, require_durable_custody,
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

/// A survivor's certified prefix as a backup.
pub struct SalvagedBackup {
    backup: VerifiedBackup,
    cut: AuthenticatedCut,
    keeper: KeeperRef,
}

impl SalvagedBackup {
    /// Salvages the survivor with the highest certified cut of
    /// `source.stream`. `lineage_floor` is the end of the cut the serving
    /// incarnation already published, or `Lsn(0)` for none (R4). Any failed
    /// rule is an error, and the caller falls back to a backup.
    pub async fn collect(source: &SalvageSource<'_>, lineage_floor: Lsn) -> Result<Self> {
        require_durable_custody(source.kms.as_ref())?;
        let anchor = source.journal.anchor();
        let mut survivors = source.journal.survivors(source.stream).await.map_err(unreadable)?.into_iter();
        let Some(Survivor { keeper, cut }) = survivors.next() else {
            return Err(Anomaly::new(
                AnomalyCategory::Unavailable,
                "rtdb/salvage-no-survivor",
                "No keeper holds a certified cut of the lost stream",
            ));
        };
        let archive = source.journal.salvage_archive(source.stream, keeper).await.map_err(unreadable)?;
        check_cut(&cut, &archive, anchor, source.stream)?;
        let end = cut.end();
        if end < lineage_floor {
            return Err(below_lineage_floor());
        }
        let retained = Arc::new(read_retained(source, keeper, end).await?);
        retained.check_leaves(&archive)?;
        for other in survivors {
            check_agreement(source, &archive, end, other).await?;
        }
        let stream = retained.stream(source);
        retained.check_base(&stream, source.store).await?;
        let backup = Self::replay(source, &stream, &cut).await?;
        Ok(Self { backup, cut, keeper })
    }

    /// Replays the retained records over their base to the cut and packs the
    /// result as a portable backup does.
    async fn replay(source: &SalvageSource<'_>, stream: &Stream, cut: &AuthenticatedCut) -> Result<VerifiedBackup> {
        let end = cut.end();
        let committed = match Committed::read_through(stream, source.store, end, None).await {
            Ok(committed) => committed,
            Err(ReplayError::Regressed(anomaly) | ReplayError::Failed { error: anomaly, .. }) => return Err(unreplayable(&anomaly)),
        };
        if committed.head != end {
            return Err(records_refused("The retained records stop before the cut"));
        }
        let generation = Generation {
            database: source.database,
            number: committed.generation,
        };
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
        let transactions = &committed.transactions;
        transactions.require_portable_checkpoint()?;
        let checkpoint = transactions.encode_binary_checkpoint()?;
        let cut_basis = transactions.index().head();
        let prior_index =
            if let Some((index, relocations)) = read_relocation_index(stream, source.store, committed.coordinates.origin).await? {
                if relocation_ids(index, &relocations).any(|id| !closure.contains(id)) {
                    return Err(invalid_backup());
                }
                Some(index)
            } else {
                None
            };
        let source_files: Vec<_> = closure.files().filter(|id| Some(*id) != prior_index).collect();
        let body_limit = PortableBackup::MAX_BYTES.checked_sub(HEADER_BYTES).ok_or_else(backup_too_large)?;
        let (transactions, files) = if source_files.is_empty() {
            (TransactState::decode_binary_checkpoint(&checkpoint, cut_basis)?, None)
        } else {
            let mut body = files::archive_prefix(&checkpoint, source_files.len())?;
            for id in source_files {
                let remaining = body_limit.checked_sub(body.len()).ok_or_else(backup_too_large)?;
                let file = read_file_bounded(source.store, source.kms.as_ref(), id, remaining).await?;
                if file.generation != generation {
                    return Err(backup_dependencies());
                }
                files::append_archive_file(&mut body, id, &file.bytes)?;
            }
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
            authentication: BackupAuthentication {
                source: None,
                installation: None,
            },
        };
        let manifest_sha256 = salvage_digest(source.stream, cut);
        VerifiedBackup::assemble(backup_source, manifest_sha256, transactions, files, source.kms.clone(), generation).await
    }

    /// The signed cut this backup stops at: the loss point it declares.
    pub fn cut(&self) -> &AuthenticatedCut {
        &self.cut
    }

    /// The survivor the records came from.
    pub fn keeper(&self) -> KeeperRef {
        self.keeper
    }

    /// The install input, the same one a verified portable backup is.
    pub fn into_backup(self) -> VerifiedBackup {
        self.backup
    }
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
        || !archive.cut().same_prefix(cut)
    {
        return Err(Anomaly::fault(
            "rtdb/salvage-cut",
            "The survivor's certified cut does not verify against the source anchor for the lost stream",
        ));
    }
    Ok(())
}

/// R5: another keeper that reports a different record at a position this cut
/// covers contradicts a certified prefix. That is a fault, and recovery stops.
async fn check_agreement(source: &SalvageSource<'_>, archive: &HistoryArchive, end: Lsn, other: Survivor) -> Result<()> {
    let anchor = source.journal.anchor();
    // A keeper that cannot be read, or whose evidence does not verify, reports
    // nothing.
    let Ok(theirs) = source.journal.salvage_archive(source.stream, other.keeper).await else {
        return Ok(());
    };
    if other.cut.verify(anchor).is_err() || theirs.verify(anchor).is_err() || theirs.cut().stream() != source.stream {
        return Ok(());
    }
    if theirs.cut().same_prefix(&archive.cut()) {
        return Ok(());
    }
    agree(archive, &theirs, end)
}

/// Both archives hold the same record at every position through `end` they
/// share.
fn agree(ours: &HistoryArchive, theirs: &HistoryArchive, end: Lsn) -> Result<()> {
    for at in 1..=end.0.min(theirs.cut().end().0) {
        match (ours.leaf(Lsn(at)), theirs.leaf(Lsn(at))) {
            (Ok(a), Ok(b)) if (a.writer_epoch, a.payload_sha256) == (b.writer_epoch, b.payload_sha256) => (),
            _ => {
                return Err(Anomaly::fault(
                    "rtdb/recovery-source-conflict",
                    format!("Another keeper reports a different record at position {at} of the lost stream"),
                ));
            }
        }
    }
    Ok(())
}

/// The survivor's retained records `[floor, cut]`, in order.
struct Retained {
    floor: Lsn,
    records: Vec<(Lsn, Bytes)>,
}

/// Reads every retained record through `end` from one survivor. Salvage never
/// reads past its certified cut, so an uncertified tail is never here.
async fn read_retained(source: &SalvageSource<'_>, keeper: KeeperRef, end: Lsn) -> Result<Retained> {
    let mut retained = Retained {
        floor: Lsn(0),
        records: Vec::new(),
    };
    let mut from = Lsn(1);
    while retained.records.last().is_none_or(|(at, _)| *at < end) {
        match source.journal.salvage_read(source.stream, keeper, from, PAGE).await {
            Ok(page) => {
                retained.extend(page.floor, page.head, page.records, end)?;
                from = Lsn(retained.floor.0 + retained.records.len() as u64);
            }
            Err(ContractError::Trimmed { floor }) if retained.floor == Lsn(0) && floor > from => {
                if floor > end {
                    return Err(base_missing());
                }
                from = floor;
            }
            Err(error) => return Err(unreadable(error)),
        }
    }
    Ok(retained)
}

impl Retained {
    /// R3: appends one page, which must continue the records so far
    /// contiguously and stop at the cut.
    fn extend(&mut self, floor: Lsn, head: Lsn, records: Vec<(Lsn, Bytes)>, end: Lsn) -> Result<()> {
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
    fn check_leaves(&self, archive: &HistoryArchive) -> Result<()> {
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
    fn stream(self: &Arc<Self>, source: &SalvageSource<'_>) -> Stream {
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
    fn create(&self, _: StreamId) -> BoxFuture<'_, legacy_journal::Result<()>> {
        Box::pin(async { Err(JournalError::Unsupported) })
    }

    fn seal(&self, _: StreamId, _: Epoch) -> BoxFuture<'_, legacy_journal::Result<Lsn>> {
        Box::pin(async { Err(JournalError::Unsupported) })
    }

    fn append(&self, _: StreamId, _: Epoch, _: Lsn, _: Bytes) -> BoxFuture<'_, legacy_journal::Result<Lsn>> {
        Box::pin(async { Err(JournalError::Unsupported) })
    }

    fn read(&self, _: StreamId, from: Lsn, max: usize, _: Duration) -> BoxFuture<'_, legacy_journal::Result<Page>> {
        Box::pin(async move {
            if from < self.floor {
                return Err(JournalError::Trimmed { floor: self.floor });
            }
            let skip = usize::try_from(from.0 - self.floor.0).unwrap_or(usize::MAX).min(self.records.len());
            let records = self.records[skip..].iter().take(max).cloned().collect();
            Ok(Page::new(self.floor, records, self.last()))
        })
    }

    fn head(&self, _: StreamId) -> BoxFuture<'_, legacy_journal::Result<Lsn>> {
        Box::pin(async { Ok(self.last()) })
    }

    fn trim(&self, _: StreamId, _: Epoch, _: Lsn) -> BoxFuture<'_, legacy_journal::Result<()>> {
        Box::pin(async { Err(JournalError::Unsupported) })
    }

    fn delete(&self, _: StreamId) -> BoxFuture<'_, legacy_journal::Result<()>> {
        Box::pin(async { Err(JournalError::Unsupported) })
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

fn unreadable(error: ContractError) -> Anomaly {
    journal_error(legacy_error(error))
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

fn below_lineage_floor() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb/lineage-floor",
        "The survivor's certified cut ends before the lineage floor already published for this incarnation. Restore a backup through the floor.",
    )
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, net::IpAddr};

    use legacy_journal::{ContractAsLegacy, Identity, reference::MemoryJournal};
    use rtdb_crypt::{FileKms, LocalKms};
    use rtdb_format::journal::{ObjectId, ObjectKind};
    use rtdb_store::{MemoryStore, ObjectKey};
    use rtdb_stream_journal::{InvalidProof, Journal as _, testing};
    use rtdb_tx::transact::{Cell, Op, Row, Transact, Window};
    use rtdb_types::{EntityId, StructFields, TableRef, Timestamp, Value, rtdb_v1::MAIN_BRANCH};
    use stream_logkeeper::stream::testing::{Cluster, Options};
    use tempfile::TempDir;

    use super::*;
    use crate::multi::{MultiDatabase, MultiOptions};

    const WRITER: &str = "urn:logkeeper:client:app";
    const DATABASE: Uuid = Uuid::from_u128(0x1234_5678_9abc_def0_1234_5678_9abc_def0);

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
                && survivors.iter().all(|survivor| survivor.cut.end() == size)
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
            let stream = journal.create(cluster.genesis(1)).await.unwrap();
            let vault = tempfile::tempdir().unwrap();
            let kms = keys(&vault, "source");
            let store = Arc::new(MemoryStore::default());
            let mut writer = MultiDatabase::new(
                options(DATABASE, stream, 1),
                Arc::new(ContractAsLegacy::bound(journal.clone())),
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
            assert!(cluster.uncertified_tail(stream, 2).await.unwrap() > head);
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
        let mut successor = MultiDatabase::new(
            options(destination, crate::legacy_stream(destination), 2),
            Arc::new(MemoryJournal::default().handle(Identity::from_static("urn:rtdb:test:2"))),
            Arc::new(MemoryStore::default()),
            successor_kms,
            Arc::new(|| Timestamp(10)),
        )
        .unwrap();
        successor.create().await.unwrap();
        successor.tick(&live(2)).await.unwrap();
        let installed = successor.install_portable_backup(backup).await.unwrap();
        assert_eq!(installed.source_lsn(), lost.head);
        assert_eq!(successor.transact(&put(4, 4, "four")).await.unwrap().replayed, true);
        let fresh = successor.transact(&put(5, 5, "five")).await.unwrap();
        assert!(!fresh.replayed && fresh.basis > installed.destination_basis());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_retry_names_the_same_backup() {
        let lost = Lost::new().await;
        let first = SalvagedBackup::collect(&lost.source(), lost.head).await.unwrap().into_backup();
        let retry = SalvagedBackup::collect(&lost.source(), Lsn(0)).await.unwrap().into_backup();
        assert_eq!(first.manifest_sha256(), retry.manifest_sha256());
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
        lost.cluster.forge_certified_head(keeper, lost.stream).await.unwrap();
        let error = SalvagedBackup::collect(&lost.source(), Lsn(0)).await.err().unwrap();
        assert_eq!(error.code, "rtdb/salvage-no-survivor");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_cut_of_another_anchor_or_stream_is_refused() {
        let lost = Lost::new().await;
        let survivor = lost.journal.survivors(lost.stream).await.unwrap().remove(0);
        let archive = lost.journal.salvage_archive(lost.stream, survivor.keeper).await.unwrap();
        let anchor = lost.journal.anchor();
        check_cut(&survivor.cut, &archive, anchor, lost.stream).unwrap();
        let foreign = testing::foreign_anchor(&lost.cluster);
        assert_eq!(
            check_cut(&survivor.cut, &archive, &foreign, lost.stream).unwrap_err().code,
            "rtdb/salvage-cut"
        );
        let other = StreamId(lost.stream.0 + 1);
        assert_eq!(
            check_cut(&survivor.cut, &archive, anchor, other).unwrap_err().code,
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
        let archive = lost.journal.salvage_archive(lost.stream, survivor.keeper).await.unwrap();
        let mut retained = read_retained(&lost.source(), survivor.keeper, lost.head).await.unwrap();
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
            Arc::new(MemoryJournal::default().handle(Identity::from_static("urn:rtdb:test:1"))),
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
    async fn a_keeper_reporting_another_record_is_a_source_conflict() {
        let cluster = Cluster::in_memory(Options::new([WRITER])).await.unwrap();
        let journal = StreamJournal::for_cluster(&cluster, WRITER).unwrap();
        let archive = |nonce: u128, texts: [&'static str; 3]| {
            let (cluster, journal) = (&cluster, &journal);
            async move {
                let stream = journal.create(cluster.genesis(nonce)).await.unwrap();
                assert_eq!(journal.seal(stream, Epoch(1)).await, Ok(Lsn(0)));
                for (at, text) in texts.into_iter().enumerate() {
                    assert_eq!(
                        journal.append(stream, Epoch(1), Lsn(at as u64 + 1), vec![Bytes::from(text)]).await,
                        Ok(Lsn(at as u64 + 1))
                    );
                }
                journal.archive(stream, Lsn(3)).await.unwrap()
            }
        };
        let ours = archive(1, ["a", "b", "c"]).await;
        agree(&ours, &archive(2, ["a", "b", "c"]).await, Lsn(3)).unwrap();
        let error = agree(&ours, &archive(3, ["a", "x", "c"]).await, Lsn(3)).unwrap_err();
        assert_eq!(error.code, "rtdb/recovery-source-conflict");
        // Positions above the cut are not compared.
        agree(&ours, &archive(4, ["a", "b", "z"]).await, Lsn(2)).unwrap();
    }
}
