use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_crypt::{Context, Generation};
use rtdb_format::journal::{ObjectKind, Record};
use rtdb_index::branches::BranchCut;
use rtdb_lineage::{ApplicationStream, SignedApplicationCut};
use rtdb_stream_journal::{AuthenticatedCut, Epoch, HistoryArchive, HistoryFrontier, HistorySuffix, Journal, JournalError, Lsn};
use rtdb_tx::transact::{TransactState, TransactionRecord};
use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    journal::{Stream, journal_error, next, retained_charge},
    replay::Committed,
};

use super::{
    BackupHeader, PortableBackup, PreparedBackupFiles, RecoveryBackup, SalvageSource, VerifiedBackup,
    invalid_backup, require_durable_custody, signed_cut,
    salvage::{Retained, backup_at, portable_source_files},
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

    pub async fn portable_package(&self, prefix_metadata: &[u8]) -> Result<PortableBackup> {
        let suffix = self.suffix.to_bytes().map_err(|_| invalid_backup())?;
        let size = u32::try_from(prefix_metadata.len()).map_err(|_| invalid_backup())?;
        let mut proof = Vec::with_capacity(4 + prefix_metadata.len() + suffix.len());
        proof.extend_from_slice(&size.to_be_bytes());
        proof.extend_from_slice(prefix_metadata);
        proof.extend_from_slice(&suffix);
        self.backup.package_checkpoint(&proof).await
    }

    pub fn read_lineage(proof: &[u8]) -> Result<(&[u8], HistorySuffix)> {
        let (length, rest) = proof.split_first_chunk::<4>().ok_or_else(invalid_backup)?;
        let (prefix, suffix) = rest.split_at_checked(u32::from_be_bytes(*length) as usize).ok_or_else(invalid_backup)?;
        Ok((prefix, HistorySuffix::from_bytes(suffix).map_err(|_| invalid_backup())?))
    }

    pub async fn verify_package(
        bytes: &[u8], database: Uuid, application: ApplicationStream<'_>, kms: Arc<dyn rtdb_crypt::Kms>,
        expected_prefix: &[u8],
    ) -> Result<Self> {
        require_durable_custody(kms.as_ref())?;
        let header = BackupHeader::parse(bytes)?;
        let (prefix, suffix) = Self::read_lineage(header.proof)?;
        let cut = suffix.cut();
        if prefix != expected_prefix || header.cut.basis.incarnation() != *database.as_bytes()
            || cut.stream() != application.stream || cut.journal() != application.anchor.journal() || cut.end() != header.through_lsn
        {
            return Err(invalid_backup());
        }
        suffix.verify(application.anchor).map_err(|_| invalid_backup())?;
        let backup = PortableBackup::open_at_cut(bytes, header, cut, kms).await?;
        Ok(Self { suffix, backup })
    }

    pub fn prefix_cut(&self) -> Result<SignedApplicationCut> {
        let cut = self.cut();
        Ok(SignedApplicationCut {
            journal: cut.journal().0, stream: cut.stream(), through: self.suffix.prefix().end(),
            root: self.suffix.prefix().root().map_err(|_| invalid_backup())?,
        })
    }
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
        &self, binding: [u8; 32], bytes: &[u8], source: &SalvageSource<'_>, sealed: SignedApplicationCut,
    ) -> Result<Option<PreparedRecoveryBackup>> {
        let base = self.open_replay_base(binding, bytes).await?;
        let (prefix, checkpoint) = ReplayPrefix::decode(&base.bytes)?;
        if sealed.journal != source.journal.anchor().journal().0 || sealed.stream != source.stream
            || prefix.cut.journal != sealed.journal || prefix.cut.stream != sealed.stream
            || prefix.cut.through > sealed.through || prefix.state_cut.basis.incarnation() != *source.database.as_bytes()
        {
            return Err(invalid_backup());
        }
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
        let mut stream = Stream::new(source.database, source.stream, Arc::new(source.journal.clone()), source.kms.clone());
        stream.activation_scope = source.activation_scope;
        let checkpoint = match rtdb_crypt::open(source.kms.as_ref(), source.database, Context::CustodyValue { binding }, checkpoint).await {
            Err(error) if generation_unavailable(&error) => return Ok(None),
            result => result?,
        };
        if checkpoint.generation.number != prefix.generation { return Err(invalid_backup()); }
        let mut state = Committed::empty(&stream, from);
        state.transactions = TransactState::decode_binary_checkpoint(&checkpoint.bytes, prefix.state_cut)?;
        state.epoch = prefix.epoch;
        state.generation = prefix.generation;
        state.lease = prefix.lease;
        state.released = prefix.released;
        state.coordinates.offset = prefix.position_offset;
        state.store_purge_floor = prefix.store_purge_floor;
        let mut digests = Vec::with_capacity(tail.records.len());
        let mut entries = Vec::with_capacity(tail.records.len());
        for (at, bytes) in tail.records {
            let entry = match stream.decode_unproven(at, &bytes).await {
                Err(error) if generation_unavailable(&error) => return Ok(None),
                result => result?,
            };
            if !replays_over_prepared_base(&entry.record)? { return Ok(None); }
            digests.push((entry.epoch, Sha256::digest(&bytes).into()));
            entries.push((at, entry, retained_charge(bytes.len(), false)));
        }
        let records = entries.len();
        let suffix = HistorySuffix::new(cut, prefix.frontier, digests);
        suffix.verify(source.journal.anchor()).map_err(|_| source_conflict())?;
        for (at, entry, charge) in entries {
            state.apply(at, entry, charge)?;
        }
        let files = prefix.files.iter().map(|id| id.parse()).collect::<Result<Vec<rtdb_format::journal::ObjectId>>>()?;
        if files.iter().any(|id| id.database != source.database || id.kind != ObjectKind::File) {
            return Err(invalid_backup());
        }
        let backup = backup_at(source, &state, suffix.cut(), files, Some(self)).await?;
        tracing::info!(target: "rtdb::recovery", stream = ?source.stream, base_lsn = prefix.cut.through.0,
            sealed_lsn = sealed.through.0, replayed_records = records, certificate_bytes = suffix.certificate_bytes(),
            "Replayed prepared recovery tail");
        Ok(Some(PreparedRecoveryBackup { suffix, backup }))
    }
}

impl ReplayPrefix {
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
