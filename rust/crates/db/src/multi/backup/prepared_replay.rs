use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_crypt::{Context, Generation, Kms, Plaintext};
use rtdb_format::journal::{ObjectId, Record};
use rtdb_index::branches::BranchCut;
use rtdb_lineage::{ApplicationStream, SignedApplicationCut};
use rtdb_stream_journal::{AuthenticatedCut, Epoch, HistoryArchive, HistoryFrontier, HistorySuffix, Journal, JournalError, Lsn};
use rtdb_tx::transact::{TransactState, TransactionRecord};
use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    ActivationScope,
    journal::{Stream, journal_error, next, retained_charge},
    replay::{BackupAuthentication, BackupSource, Committed},
};

use super::{
    BackupFormat, BackupHeader, PortableBackup, PreparedBackupFiles, RecoveryBackup, SalvageSource, VerifiedBackup,
    backup_too_large, files::{self, ArchivedFiles, Attachment}, invalid_backup, require_durable_custody, signed_cut,
    salvage::{Retained, portable_source_files},
};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ReplayPrefix {
    cut: SignedApplicationCut,
    frontier: HistoryFrontier,
    state_cut: BranchCut,
    retained_floor: Lsn,
    epoch: Epoch,
    generation: u64,
    lease: Option<(Epoch, i64)>,
    released: Option<Epoch>,
    position_offset: u64,
    store_purge_floor: u64,
    files: Vec<String>,
}

impl RecoveryBackup {
    pub async fn prepare_replay_base(
        &self, source: &SalvageSource<'_>, destination: &PreparedBackupFiles<'_>, binding: [u8; 32],
    ) -> Result<Option<Bytes>> {
        let cut = signed_cut(self.cut());
        if cut.journal != source.journal.anchor().journal().0 || cut.stream != source.stream
            || self.backup.source_basis().incarnation() != *source.database.as_bytes()
        {
            return Err(invalid_backup());
        }
        let floor = match source.journal.retained_prefix(source.stream).await {
            Ok(view) if view.floor <= cut.through => view.floor,
            Ok(_) | Err(JournalError::Unavailable | JournalError::NotFound) => return Ok(None),
            Err(error) => return Err(journal_error(error)),
        };
        let Some(retained) = read_certified_range(source, self.archive(), floor, floor, cut.through).await? else {
            return Ok(None);
        };
        let mut stream = Arc::new(retained).stream(source);
        stream.verified_archive = Some(self.archive.clone());
        let state = match Committed::read_through(&stream, source.store, cut.through, None).await {
            Ok(state) => state,
            Err(error) => {
                let error = error.anomaly();
                if error.is(rtdb_types::AnomalyKind::MissingObject) || generation_unavailable(&error) { return Ok(None); }
                return Err(error);
            }
        };
        let state_cut = state.transactions.index().head();
        if state.head != cut.through || state.journal_floor != floor || state.retired.is_some()
            || state.rotation.is_some() || !state.holds.checkpoint().is_empty()
            || !state.store_holds.checkpoint().is_empty()
            || state.transactions.recover_pending().is_some() || state.transactions.pending_erasure().is_some()
            || state_cut != self.backup.source.cut || state.generation != self.backup.source_generation.number
        {
            return Ok(None);
        }
        let files = portable_source_files(source, &stream, &state).await?;
        if !files.iter().copied().eq(self.backup.files.iter().flat_map(|files| files.entries()).map(|(id, _)| id)) {
            return Ok(None);
        }
        let prefix = ReplayPrefix {
            cut, frontier: self.archive().frontier().map_err(|_| invalid_backup())?,
            state_cut, retained_floor: floor, epoch: state.epoch, generation: state.generation,
            lease: state.lease, released: state.released, position_offset: state.coordinates.offset,
            store_purge_floor: state.store_purge_floor, files: files.into_iter().map(|id| id.to_string()).collect(),
        };
        let metadata = serde_json::to_vec(&prefix).map_err(|_| invalid_backup())?;
        let checkpoint = state.transactions.encode_binary_checkpoint()?;
        let limit = PortableBackup::MAX_BYTES;
        if metadata.len() + checkpoint.len() + 4 >= limit { return Ok(None); }
        let context = Context::CustodyValue { binding };
        let generation = Generation { database: source.database, number: prefix.generation };
        let checkpoint = match rtdb_crypt::seal(source.kms.as_ref(), generation, context, &checkpoint).await {
            Err(error) if generation_unavailable(&error) => return Ok(None),
            result => result?,
        };
        let mut plaintext = Vec::with_capacity(4 + metadata.len() + checkpoint.len());
        plaintext.extend_from_slice(&(metadata.len() as u32).to_be_bytes());
        plaintext.extend_from_slice(&metadata);
        plaintext.extend_from_slice(&checkpoint);
        let sealed = rtdb_crypt::seal(destination.keys, destination.generation, context, &plaintext).await?;
        Ok((sealed.len() <= limit).then(|| Bytes::from(sealed)))
    }
}

pub struct PreparedRecoveryBackup {
    suffix: HistorySuffix,
    backup: VerifiedBackup,
}

impl PreparedRecoveryBackup {
    pub fn cut(&self) -> &AuthenticatedCut { self.suffix.cut() }

    pub fn into_backup(self) -> VerifiedBackup { self.backup }

    pub fn read_lineage(proof: &[u8]) -> Result<(&[u8], HistorySuffix)> {
        let (prefix, suffix) = take_frame(proof)?;
        Ok((prefix, HistorySuffix::from_bytes(suffix).map_err(|_| invalid_backup())?))
    }

    pub fn prefix_cut(&self) -> Result<SignedApplicationCut> {
        let cut = self.cut();
        Ok(SignedApplicationCut {
            journal: cut.journal().0, stream: cut.stream(), through: self.suffix.prefix().end(),
            root: self.suffix.prefix().root().map_err(|_| invalid_backup())?,
        })
    }
}

pub struct PreparedReplaySource<'a> {
    pub database: Uuid,
    pub application: ApplicationStream<'a>,
    pub scope: Option<ActivationScope>,
    pub keys: Arc<dyn Kms>,
}

impl PreparedBackupFiles<'_> {
    async fn open_replay_base(&self, binding: [u8; 32], bytes: &[u8]) -> Result<rtdb_crypt::Plaintext> {
        if bytes.len() > PortableBackup::MAX_BYTES { return Err(invalid_backup()); }
        let base = rtdb_crypt::open(self.keys, self.generation.database, Context::CustodyValue { binding }, bytes).await?;
        if base.generation != self.generation { return Err(invalid_backup()); }
        Ok(base)
    }

    pub async fn replay_base_cut(&self, binding: [u8; 32], bytes: &[u8]) -> Result<SignedApplicationCut> {
        let base = self.open_replay_base(binding, bytes).await?;
        Ok(ReplayPrefix::decode(&base.bytes)?.0.cut)
    }

    pub async fn replay_sealed_tail(
        &self, binding: [u8; 32], image: &[u8], source: &SalvageSource<'_>, sealed: SignedApplicationCut,
        prefix_metadata: &[u8],
    ) -> Result<Option<(PortableBackup, PreparedRecoveryBackup)>> {
        let base = self.open_replay_base(binding, image).await?;
        let (prefix, checkpoint) = ReplayPrefix::decode(&base.bytes)?;
        let replay = PreparedReplaySource {
            database: source.database,
            application: ApplicationStream { stream: source.stream, anchor: source.journal.anchor() },
            scope: source.activation_scope,
            keys: source.kms.clone(),
        };
        prefix.require_source(&replay, sealed)?;
        match source.journal.retained_prefix(source.stream).await {
            Ok(view) if view.head == sealed.through && view.floor == prefix.retained_floor => (),
            Ok(_) | Err(JournalError::Unavailable | JournalError::NotFound) => return Ok(None),
            Err(error) => return Err(journal_error(error)),
        }
        let cut = match source.journal.cut(source.stream, sealed.through).await {
            Ok(cut) => cut,
            Err(JournalError::Unavailable | JournalError::NotFound) => return Ok(None),
            Err(error) => return Err(journal_error(error)),
        };
        if signed_cut(&cut) != sealed { return Err(source_conflict()); }
        let from = next(prefix.cut.through)?;
        let Some(tail) = read_range(source, prefix.retained_floor, from, sealed.through).await? else {
            return Ok(None);
        };
        let records = tail.records.iter().map(|(at, bytes)| (*at, bytes.as_ref())).collect::<Vec<_>>();
        let (state, suffix) = match prefix.replay(&replay, binding, checkpoint, cut, &records).await {
            Ok(Some(replayed)) => replayed,
            Ok(None) => return Ok(None),
            Err(error) if generation_unavailable(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
        let mut payload = Sha256::digest(image).to_vec();
        for (_, bytes) in &records {
            if payload.len() + 4 + bytes.len() > PortableBackup::MAX_BYTES { return Ok(None); }
            write_frame(&mut payload, bytes)?;
        }
        let mut body = files::archive_prefix(&payload, prefix.files.len())?;
        for key in &prefix.files {
            let id: ObjectId = key.parse()?;
            let Some(receipt) = self.lookup(id).await? else { return Ok(None); };
            if body.len() + receipt.len() > PortableBackup::MAX_BYTES { return Ok(None); }
            files::append_archive_file(&mut body, id, Attachment::Prepared(&receipt))?;
        }
        let generation = Generation { database: replay.database, number: prefix.generation };
        let cut_basis = state.transactions.index().head();
        let mut proof = Vec::new();
        write_frame(&mut proof, prefix_metadata)?;
        proof.extend_from_slice(&suffix.to_bytes().map_err(|_| invalid_backup())?);
        let package = match PortableBackup::seal(
            replay.keys.as_ref(), generation, cut_basis, sealed.through, &proof, BackupFormat::PreparedTail, &body,
        ).await {
            Ok(package) => package,
            Err(error) if error.code == "rtdb/backup-size" => return Ok(None),
            Err(error) => return Err(error),
        };
        let (_, files) = ArchivedFiles::parse(Plaintext { generation, bytes: body.into() }, replay.database)?;
        prefix.require_files(&files)?;
        let backup = replay.assemble(&package.0, &suffix, state.transactions, files, generation).await?;
        tracing::info!(target: "rtdb::recovery", stream = ?source.stream, base_lsn = prefix.cut.through.0,
            sealed_lsn = sealed.through.0, replayed_records = records.len(), certificate_bytes = suffix.certificate_bytes(),
            replay_base_bytes = image.len(), tail_package_bytes = package.0.len(), "Replayed prepared recovery tail");
        Ok(Some((package, PreparedRecoveryBackup { suffix, backup })))
    }

    pub async fn open_sealed_tail(
        &self, binding: [u8; 32], image: &[u8], source: PreparedReplaySource<'_>, bytes: &[u8],
        expected_prefix: &[u8],
    ) -> Result<PreparedRecoveryBackup> {
        require_durable_custody(source.keys.as_ref())?;
        let header = BackupHeader::parse(bytes)?;
        let (metadata, saved_suffix) = PreparedRecoveryBackup::read_lineage(header.proof)?;
        let cut = saved_suffix.cut();
        if header.format != BackupFormat::PreparedTail || metadata != expected_prefix
            || header.cut.basis.incarnation() != *source.database.as_bytes() || cut.end() != header.through_lsn
        {
            return Err(invalid_backup());
        }
        let base = self.open_replay_base(binding, image).await?;
        let (prefix, checkpoint) = ReplayPrefix::decode(&base.bytes)?;
        prefix.require_source(&source, signed_cut(cut))?;
        let plaintext = header.open_plaintext(source.keys.as_ref()).await?;
        if plaintext.generation.number != prefix.generation { return Err(invalid_backup()); }
        let generation = plaintext.generation;
        let (payload, files) = ArchivedFiles::parse(plaintext, source.database)?;
        prefix.require_files(&files)?;
        let (digest, mut tail) = files.as_bytes()[payload].split_first_chunk::<32>().ok_or_else(invalid_backup)?;
        if *digest != <[u8; 32]>::from(Sha256::digest(image)) { return Err(invalid_backup()); }
        let mut records = Vec::new();
        while !tail.is_empty() {
            let (record, rest) = take_frame(tail)?;
            let at = Lsn(prefix.cut.through.0.checked_add(records.len() as u64 + 1).ok_or_else(invalid_backup)?);
            if at > cut.end() || record.is_empty() { return Err(invalid_backup()); }
            records.push((at, record));
            tail = rest;
        }
        let (state, suffix) = prefix.replay(&source, binding, checkpoint, cut.clone(), &records).await?
            .ok_or_else(invalid_backup)?;
        if state.transactions.index().head() != header.cut
            || suffix.to_bytes().map_err(|_| invalid_backup())? != saved_suffix.to_bytes().map_err(|_| invalid_backup())?
        {
            return Err(invalid_backup());
        }
        let backup = source.assemble(bytes, &suffix, state.transactions, files, generation).await?;
        Ok(PreparedRecoveryBackup { suffix, backup })
    }
}

impl PreparedReplaySource<'_> {
    async fn assemble(
        self, bytes: &[u8], suffix: &HistorySuffix, mut transactions: TransactState, files: ArchivedFiles, generation: Generation,
    ) -> Result<VerifiedBackup> {
        let source = BackupSource {
            cut: transactions.index().head(), through_lsn: suffix.cut().end(),
            authentication: BackupAuthentication { signed_source: signed_cut(suffix.cut()), signed_installation: None },
        };
        transactions.normalize_portable_receipts();
        let files = (!files.is_empty()).then_some(files);
        VerifiedBackup::assemble(source, Sha256::digest(bytes).into(), transactions, files, self.keys, generation).await
    }
}

impl ReplayPrefix {
    fn require_source(&self, source: &PreparedReplaySource<'_>, sealed: SignedApplicationCut) -> Result<()> {
        if sealed.journal != source.application.anchor.journal().0 || sealed.stream != source.application.stream
            || self.cut.journal != sealed.journal || self.cut.stream != sealed.stream
            || self.cut.through > sealed.through || self.state_cut.basis.incarnation() != *source.database.as_bytes()
        {
            return Err(invalid_backup());
        }
        Ok(())
    }

    fn require_files(&self, files: &ArchivedFiles) -> Result<()> {
        if !files.entries().all(|(_, file)| matches!(file, Attachment::Prepared(_)))
            || !files.entries().map(|(id, _)| id.to_string()).eq(self.files.iter().cloned())
        {
            return Err(invalid_backup());
        }
        Ok(())
    }

    async fn replay(
        &self, source: &PreparedReplaySource<'_>, binding: [u8; 32], checkpoint: &[u8], cut: AuthenticatedCut,
        records: &[(Lsn, &[u8])],
    ) -> Result<Option<(Committed, HistorySuffix)>> {
        let mut digests = Vec::with_capacity(records.len());
        let mut entries = Vec::with_capacity(records.len());
        let from = next(self.cut.through)?;
        for (index, &(at, bytes)) in records.iter().enumerate() {
            if at.0.checked_sub(from.0) != Some(index as u64) { return Err(invalid_backup()); }
            let entry = Stream::decode_record(source.keys.as_ref(), source.database, source.scope, at, bytes).await?;
            if !replays_over_prepared_base(&entry.record)? { return Ok(None); }
            digests.push((entry.epoch, Sha256::digest(bytes).into()));
            entries.push((at, entry, retained_charge(bytes.len(), false)));
        }
        let suffix = HistorySuffix::new(cut, self.frontier.clone(), digests);
        suffix.verify(source.application.anchor).map_err(|_| source_conflict())?;
        let checkpoint = rtdb_crypt::open(source.keys.as_ref(), source.database, Context::CustodyValue { binding }, checkpoint).await?;
        if checkpoint.generation.number != self.generation { return Err(invalid_backup()); }
        let mut state = Committed::empty_for(source.database, from);
        state.transactions = TransactState::decode_binary_checkpoint(&checkpoint.bytes, self.state_cut)?;
        state.epoch = self.epoch;
        state.generation = self.generation;
        state.lease = self.lease;
        state.released = self.released;
        state.coordinates.offset = self.position_offset;
        state.store_purge_floor = self.store_purge_floor;
        for (at, entry, charge) in entries {
            state.apply(at, entry, charge)?;
        }
        Ok(Some((state, suffix)))
    }

    fn decode(bytes: &[u8]) -> Result<(Self, &[u8])> {
        let (length, rest) = bytes.split_first_chunk::<4>().ok_or_else(invalid_backup)?;
        let (metadata, checkpoint) = rest.split_at_checked(u32::from_be_bytes(*length) as usize).ok_or_else(invalid_backup)?;
        let prefix: Self = serde_json::from_slice(metadata).map_err(|_| invalid_backup())?;
        if !prefix.cut.valid() || prefix.retained_floor == Lsn(0) || prefix.retained_floor > prefix.cut.through
            || prefix.generation == 0 || checkpoint.is_empty()
            || prefix.frontier.end() != prefix.cut.through || prefix.frontier.root() != Ok(prefix.cut.root)
        {
            return Err(invalid_backup());
        }
        Ok((prefix, checkpoint))
    }
}

fn write_frame(bytes: &mut Vec<u8>, value: &[u8]) -> Result<()> {
    let len = u32::try_from(value.len()).map_err(|_| backup_too_large())?;
    bytes.extend_from_slice(&len.to_be_bytes());
    bytes.extend_from_slice(value);
    Ok(())
}

fn take_frame(bytes: &[u8]) -> Result<(&[u8], &[u8])> {
    let (length, rest) = bytes.split_first_chunk::<4>().ok_or_else(invalid_backup)?;
    rest.split_at_checked(u32::from_be_bytes(*length) as usize).ok_or_else(invalid_backup)
}

fn generation_unavailable(error: &Anomaly) -> bool {
    matches!(error.code.as_str(), "rtdb/erased-under-view" | "rtdb.crypt/unknown-generation")
}

fn source_conflict() -> Anomaly {
    Anomaly::fault("rtdb/recovery-source-conflict", "The sealed source does not extend the prepared replay base")
}

fn replays_over_prepared_base(record: &Record) -> Result<bool> {
    Ok(match record {
        Record::Tx { objects, payload } => objects.is_empty() && TransactionRecord::timed_journal_cutoff(payload)?.is_none(),
        Record::Lease { .. } | Record::WriterRelease { .. } | Record::RankedCatalog(_)
        | Record::Settle { .. } | Record::Refuse { .. } => true,
        _ => false,
    })
}

async fn read_certified_range(
    source: &SalvageSource<'_>, archive: &HistoryArchive, floor: Lsn, start: Lsn, end: Lsn,
) -> Result<Option<Retained>> {
    let Some(retained) = read_range(source, floor, start, end).await? else { return Ok(None); };
    retained.check_leaves(archive)?;
    Ok(Some(retained))
}

async fn read_range(source: &SalvageSource<'_>, floor: Lsn, start: Lsn, end: Lsn) -> Result<Option<Retained>> {
    let mut retained = Retained { floor: start, records: Vec::new() };
    let mut from = start;
    while from <= end {
        let mut page = match source.journal.read(source.stream, from, 128, Duration::ZERO).await {
            Ok(page) if page.floor == floor && page.head >= end => page,
            Ok(_) | Err(JournalError::Trimmed { .. } | JournalError::Unavailable | JournalError::NotFound) => return Ok(None),
            Err(error) => return Err(journal_error(error)),
        };
        page.records.retain(|(at, _)| *at <= end);
        retained.extend(start, end, page.records, end)?;
        from = Lsn(start.0.checked_add(retained.records.len() as u64).ok_or_else(invalid_backup)?);
    }
    Ok(Some(retained))
}
