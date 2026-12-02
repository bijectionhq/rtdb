use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, Mutex}, time::{Duration, Instant}};

use bytes::Bytes;
use prost::Message;
use ring::rand::{SecureRandom, SystemRandom};
use rtdb_crypt::{Context, DataKey, Generation, Kms, Plaintext};
use rtdb_format::journal::{ObjectId, Record};
use rtdb_index::branches::{BranchCut, BranchEffect, BranchIndex};
use rtdb_lineage::{ApplicationStream, SignedApplicationCut};
use rtdb_stream_journal::{AuthenticatedCut, Epoch, HistoryArchive, HistoryFrontier, HistorySuffix, Journal, JournalError, Lsn};
use rtdb_tx::transact::{TransactState, TransactionRecord, ResolvedTransact, checkpoint_pages::{CheckpointKey, CheckpointValue}};
use rtdb_store::{ObjectKey, ObjectStore, ObjectVersionHold, read_observed_file};
use rtdb_storage::{cache::{BufferPool, CacheBudget}, sealing::cipher::Cipher};
use rtdb_types::{Anomaly, AnomalyKind, EntityId, MemoryBudget, MemoryReservation, PhysicalObjectVersion, Result, TableRef, rtdb_v1::{Basis, MAIN_BRANCH}};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    ActivationScope,
    journal::{Entry, Stream, journal_error, next, retained_charge},
    multi::{sql_checkpoint::{RecoveryRuns, RunObject, RunPack, SqlRunView}, writer_checkpoint::{Builder, Complete, Directory, Reader}},
    replay::{BackupAuthentication, BackupSource, Committed},
};

use super::{
    BackupFormat, BackupHeader, MultiDatabase, backup_context, PortableBackup, PreparedAttachments, PreparedBackupFiles, RecoveryBackup, SalvageSource, VerifiedBackup,
    backup_too_large, files::{self, ArchivedFiles, Attachment}, invalid_backup, require_durable_custody, signed_cut,
    salvage::{Retained, portable_source_files},
};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ReplayPrefix {
    cut: SignedApplicationCut,
    frontier: HistoryFrontier,
    retained_floor: Lsn,
    state: ReplayState,
    image: PreparedImage,
    files: Vec<String>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ReplayState {
    cut: BranchCut,
    epoch: Epoch,
    generation: u64,
    lease: Option<(Epoch, i64)>,
    released: Option<Epoch>,
    position_offset: u64,
    store_purge_floor: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PreparedImage {
    object: String,
    version: Option<PhysicalObjectVersion>,
    bytes: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pages: Option<PreparedPages>,
}

const MAX_PREPARED_CATALOG_BYTES: usize = 1 << 20;
const MAX_PREPARED_SQL_DESCRIPTOR_BYTES: usize = 1 << 20;
const PREPARED_SQL_DESCRIPTOR_DOMAIN: &str = "rtdb.prepared-recovery/sql-runs";
const MAX_PREPARED_TAIL_BYTES: usize = 8 << 20;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PreparedDelta {
    pub records: u64,
    pub bytes: u64,
    pub objects: u64,
}

impl PreparedDelta {
    pub fn covers(self, usage: Self) -> bool {
        usage.records <= self.records && usage.bytes <= self.bytes && usage.objects <= self.objects
    }
}


#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PreparedPages {
    directory: Vec<u8>,
    catalog: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sql: Option<PreparedSql>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PreparedSql {
    descriptor: Vec<u8>,
    descriptor_bytes: usize,
    shared_rows: bool,
}

impl PreparedSql {
    fn open(&self, cipher: &Cipher, memory: &Arc<MemoryBudget>) -> Result<(Vec<u8>, Arc<MemoryReservation>)> {
        let charge = memory.reserve(self.descriptor_bytes.saturating_add(self.descriptor.len()))?;
        let compressed = cipher.open(PREPARED_SQL_DESCRIPTOR_DOMAIN, &self.descriptor)?;
        let descriptor = zstd::bulk::decompress(&compressed, self.descriptor_bytes).map_err(|_| invalid_backup())?;
        if descriptor.len() != self.descriptor_bytes { return Err(invalid_backup()); }
        Ok((descriptor, charge))
    }
}

impl PreparedPages {
    fn open(&self, image: &PreparedImage, cut: BranchCut) -> Result<(Directory, BranchIndex)> {
        if self.catalog.len() > MAX_PREPARED_CATALOG_BYTES || self.directory.len() > 4096 {
            return Err(invalid_backup());
        }
        let directory = Directory::decode(self.directory.as_slice()).map_err(|_| invalid_backup())?;
        let run_length = (image.bytes as u64).checked_sub(directory.length()).ok_or_else(invalid_backup)?;
        if !prepared_pack_fits(&directory, run_length) || self.sql.is_some() != (run_length != 0)
            || self.sql.as_ref().is_some_and(|sql| sql.descriptor.len() > MAX_PREPARED_SQL_DESCRIPTOR_BYTES
                || sql.descriptor_bytes > MAX_PREPARED_SQL_DESCRIPTOR_BYTES || sql.descriptor_bytes == 0)
        {
            return Err(invalid_backup());
        }
        let catalog: BranchIndex = ciborium::from_reader(self.catalog.as_slice()).map_err(|_| invalid_backup())?;
        if catalog.head() != cut || !catalog.can_publish_sql_checkpoint() { return Err(invalid_backup()); }
        Ok((directory, catalog))
    }
}

#[derive(Clone, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PreparedCheckpointOffer {
    generation: Generation,
    image: PreparedImage,
    binding: [u8; 32],
    cut: BranchCut,
    capsule: Vec<u8>,
}

impl std::fmt::Debug for PreparedCheckpointOffer {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("PreparedCheckpointOffer").field("generation", &self.generation).finish_non_exhaustive()
    }
}

impl PreparedCheckpointOffer {
    pub fn incarnation(&self) -> Uuid { self.generation.database }
}

#[derive(Default)]
pub struct PreparedCheckpointCache(Mutex<Option<CachedCheckpoint>>);

#[derive(Clone)]
struct CachedCheckpoint {
    generation: Generation,
    image: PreparedImage,
    binding: [u8; 32],
    cut: BranchCut,
    key_digest: [u8; 32],
    state: TransactState,
    expires: Instant,
}

impl std::fmt::Debug for PreparedCheckpointCache {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("PreparedCheckpointCache").finish_non_exhaustive()
    }
}

impl PreparedCheckpointCache {
    pub fn fork(&self) -> Arc<Self> {
        self.expire();
        Arc::new(Self(Mutex::new(self.0.lock().unwrap().clone())))
    }

    pub fn expire(&self) {
        let mut slot = self.0.lock().unwrap();
        if slot.as_ref().is_some_and(|entry| Instant::now() >= entry.expires) {
            *slot = None;
        }
    }

    pub async fn warm(&self, offer: &PreparedCheckpointOffer, store: &dyn ObjectStore, kms: &dyn Kms) -> Result<()> {
        if offer.image.version.is_none() || offer.capsule.len() > 4096 { return Err(invalid_backup()); }
        if let Some(pages) = &offer.image.pages {
            let (directory, _) = pages.open(&offer.image, offer.cut)?;
            directory.check()?;
            offer.open_key(kms).await?;
            offer.image.observe(offer.image.object(offer.generation)?, store).await?;
            return Ok(());
        }
        offer.transactions(store, kms, Some(self)).await.map(drop)
    }
}

pub(super) struct PreparedSourcePages {
    reader: Reader,
    memory: Arc<MemoryBudget>,
    _charge: Arc<MemoryReservation>,
}

impl PreparedSourcePages {
    pub(super) async fn receipt(&self, state: &TransactState, key: &[u8]) -> Result<rtdb_tx::transact::Receipt> {
        let mut found = self.reader.lookup(&[CheckpointKey::Receipt(None, key.to_vec())], &self.memory).await?;
        let Some((_, CheckpointValue::Receipt(receipt), _charge)) = found.pop() else { return state.tx_status(key); };
        if !receipt.matches_key(None, key) { return Err(invalid_backup()); }
        TransactState::for_point_decision(state.index().clone(), Some(receipt)).tx_status(key)
    }
}

impl PreparedCheckpointOffer {
    async fn open_pages(
        &self, store: Arc<dyn ObjectStore>, kms: &dyn Kms, memory: &Arc<MemoryBudget>,
    ) -> Result<(BranchIndex, Reader, DataKey, u64)> {
        let pages = self.image.pages.as_ref().ok_or_else(invalid_backup)?;
        let (directory, catalog) = pages.open(&self.image, self.cut)?;
        let key = self.open_key(kms).await?;
        let id = self.image.object(self.generation)?;
        self.image.observe(id, store.as_ref()).await?;
        let pool = Arc::new(BufferPool::with_budget(store, CacheBudget::with_memory(Arc::clone(memory))));
        let writer_length = directory.length();
        let reader = Reader::new(directory, Cipher::new(&key[..])?, id, pool)?
            .for_prepared(self.image.bytes as u64, self.image.version.clone())?;
        Ok((catalog, reader, key, writer_length))
    }

    async fn open_key(&self, kms: &dyn Kms) -> Result<DataKey> {
        let context = Context::CustodyValue { binding: self.binding };
        let key = rtdb_crypt::open(kms, self.generation.database, context, &self.capsule).await?;
        if key.generation != self.generation { return Err(invalid_backup()); }
        Ok(DataKey::new(key.bytes.as_slice().try_into().map_err(|_| invalid_backup())?))
    }

    async fn transactions(&self, store: &dyn ObjectStore, kms: &dyn Kms, cache: Option<&PreparedCheckpointCache>) -> Result<TransactState> {
        let context = Context::CustodyValue { binding: self.binding };
        let key = self.open_key(kms).await?;
        if let Some(pages) = &self.image.pages {
            let (directory, _) = pages.open(&self.image, self.cut)?;
            let id = self.image.object(self.generation)?;
            let writer_cipher = Cipher::new(&key[..])?;
            let memory = MemoryBudget::new(PortableBackup::MAX_BYTES.saturating_mul(4));
            let (paged, runs) = if let Some(sql) = &pages.sql {
                let writer_length = usize::try_from(directory.length()).map_err(|_| invalid_backup())?;
                let run_length = self.image.bytes - writer_length;
                let accounted = directory.decode_limit().max(directory.length()).saturating_add(run_length as u64);
                let charge = memory.reserve(usize::try_from(accounted).map_err(|_| invalid_backup())?.saturating_mul(3))?;
                let observed = store.observe_fresh_exact(&ObjectKey::new(id.to_string())?, self.image.bytes).await?;
                if observed.version != self.image.version || Sha256::digest(&observed.value)[..] != id.digest {
                    return Err(invalid_backup());
                }
                let sql_charge = Arc::clone(&charge);
                let runs = if sql.shared_rows {
                    let (descriptor, _descriptor_charge) = sql.open(&writer_cipher, &memory)?;
                    let cut = rebase_cut(self.cut, self.generation.database);
                    Some(RecoveryRuns::from_prepared(&descriptor, cut, observed.value.slice(writer_length..), sql_charge)?)
                } else {
                    None
                };
                let paged = Complete::from_bytes(directory, writer_cipher, observed.value.slice(..writer_length), charge)?;
                (paged, runs)
            } else {
                (Complete::read_observed(directory, writer_cipher, id, store, &memory, self.image.version.as_ref()).await?, None)
            };
            tracing::info!(target: "rtdb::recovery", checkpoint = %id, bytes = self.image.bytes, "Read prepared checkpoint image");
            let state = TransactState::restore_paged_checkpoint(&paged.control()?, paged.entries(), self.cut, |index| {
                match runs { Some(runs) => runs.assemble(index), None => Ok(index) }
            })?;
            kms.check_readable(self.generation).await?;
            return Ok(state);
        }
        let key_digest = Sha256::digest(&key[..]).into();
        let cache = cache.filter(|_| self.image.version.is_some());
        if let Some(cache) = cache {
            cache.expire();
            let cached = cache.0.lock().unwrap().as_ref().filter(|entry| {
                entry.generation == self.generation && entry.image == self.image && entry.binding == self.binding
                    && entry.cut == self.cut && entry.key_digest == key_digest
            }).map(|entry| entry.state.clone());
            if let Some(state) = cached {
                self.image.observe(self.image.object(self.generation)?, store).await?;
                return Ok(state);
            }
        }
        let ciphertext = self.image.read(store, kms, self.generation).await?;
        let checkpoint = rtdb_crypt::open_detached(self.generation, context, &key, &ciphertext.bytes)?;
        let state = TransactState::decode_binary_checkpoint(&checkpoint, self.cut)?;
        if let Some(cache) = cache {
            *cache.0.lock().unwrap() = Some(CachedCheckpoint {
                generation: self.generation, image: self.image.clone(), binding: self.binding,
                cut: self.cut, key_digest, state: state.clone(), expires: Instant::now() + Duration::from_secs(90),
            });
        }
        Ok(state)
    }
}

impl MultiDatabase {
    pub async fn prepare_replay_base(
        &mut self, backup: &RecoveryBackup, source: &SalvageSource<'_>, binding: [u8; 32],
    ) -> Result<Option<Bytes>> {
        let cut = signed_cut(backup.cut());
        if cut.journal != source.journal.anchor().journal().0 || cut.stream != source.stream
            || backup.backup.source_basis().incarnation() != *source.database.as_bytes()
        {
            return Err(invalid_backup());
        }
        let floor = match source.journal.retained_prefix(source.stream).await {
            Ok(view) if view.floor <= cut.through => view.floor,
            Ok(_) | Err(JournalError::Unavailable | JournalError::NotFound) => return Ok(None),
            Err(error) => return Err(journal_error(error)),
        };
        let Some(retained) = read_certified_range(source, backup.archive(), floor, floor, cut.through).await? else {
            return Ok(None);
        };
        let mut stream = Arc::new(retained).stream(source);
        stream.verified_archive = Some(backup.archive.clone());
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
            || state_cut != backup.backup.source.cut || state.generation != backup.backup.custody_generation.number
        {
            return Ok(None);
        }
        let files = portable_source_files(source, &stream, &state).await?;
        if !files.iter().copied().eq(backup.backup.files.iter().flat_map(|files| files.entries()).map(|(id, _)| id)) {
            return Ok(None);
        }
        let context = Context::CustodyValue { binding };
        let source_generation = Generation { database: source.database, number: state.generation };
        let generation = Generation { database: self.options.database, number: self.state().generation };
        let paged = build_prepared_pages(&state.transactions, generation.database).await?;
        let (key, image) = if let Some(PreparedPack { key, pages, bytes, _charge }) = paged {
            let lease = self.authority()?;
            let object = self.writer.as_mut().ok_or_else(crate::multi::no_writer)?.objects.reserve_file()?.seal_run_pack(bytes);
            let (bytes, version) = object.put_observed(self.store.as_ref()).await?;
            self.require_authority(lease)?;
            let id = object.id();
            let image = PreparedImage { object: id.to_string(), version, bytes, pages: Some(pages) };
            let observed = self.store.observe_fresh_exact(&ObjectKey::new(id.to_string())?, bytes).await?;
            if observed.version != image.version || Sha256::digest(&observed.value)[..] != id.digest {
                return Err(invalid_backup());
            }
            (key, image)
        } else {
            let checkpoint = state.transactions.encode_binary_checkpoint()?;
            if checkpoint.len() >= PortableBackup::MAX_BYTES { return Ok(None); }
            let (key, ciphertext) = rtdb_crypt::seal_detached(generation, context, &checkpoint)?;
            let object = self.write_file(&ciphertext).await?;
            let observed = self.store.observe_head(&ObjectKey::new(object.to_string())?).await?;
            let bytes = usize::try_from(observed.value.size).ok().filter(|size| *size <= PortableBackup::MAX_BYTES + 4096)
                .ok_or_else(backup_too_large)?;
            let image = PreparedImage { object: object.to_string(), version: observed.version, bytes, pages: None };
            let stored = image.read(self.store.as_ref(), self.stream.kms.as_ref(), generation).await?;
            if stored.bytes.as_slice() != ciphertext { return Err(invalid_backup()); }
            (key, image)
        };
        if self.stream.activation_scope.is_some() && image.version.is_none() { return Err(invalid_backup()); }
        let capsule = match rtdb_crypt::seal(source.kms.as_ref(), source_generation, context, &key[..]).await {
            Err(error) if generation_unavailable(&error) => return Ok(None),
            result => result?,
        };
        source.kms.check_readable(source_generation).await?;
        let prefix = ReplayPrefix {
            cut, frontier: backup.archive().frontier().map_err(|_| invalid_backup())?, retained_floor: floor,
            state: ReplayState {
                cut: state_cut, epoch: state.epoch, generation: state.generation, lease: state.lease, released: state.released,
                position_offset: state.coordinates.offset, store_purge_floor: state.store_purge_floor,
            },
            image, files: files.into_iter().map(|id| id.to_string()).collect(),
        };
        let metadata = serde_json::to_vec(&prefix).map_err(|_| invalid_backup())?;
        let mut plaintext = Vec::new();
        write_frame(&mut plaintext, &metadata)?;
        plaintext.extend_from_slice(&capsule);
        let sealed = rtdb_crypt::seal(self.stream.kms.as_ref(), generation, context, &plaintext).await?;
        Ok(Some(Bytes::from(sealed)))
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
        let base = rtdb_crypt::open(self.keys.as_ref(), self.generation.database, Context::CustodyValue { binding }, bytes).await?;
        if base.generation != self.generation { return Err(invalid_backup()); }
        Ok(base)
    }

    pub async fn replay_base_details(&self, binding: [u8; 32], bytes: &[u8]) -> Result<(SignedApplicationCut, ObjectId, usize)> {
        let base = self.open_replay_base(binding, bytes).await?;
        let (prefix, _) = ReplayPrefix::decode(&base.bytes)?;
        let object = prefix.image.object(self.generation)?;
        prefix.image.observe(object, self.store.as_ref()).await?;
        Ok((prefix.cut, object, prefix.image.bytes))
    }

    pub async fn verify_replay_attachments(&self, binding: [u8; 32], image: &[u8]) -> Result<PreparedAttachments> {
        let base = self.open_replay_base(binding, image).await?;
        let (prefix, _) = ReplayPrefix::decode(&base.bytes)?;
        self.verify_attachments(&prefix.files).await
    }

    pub async fn checkpoint_offer(
        &self, binding: [u8; 32], image: &[u8], source: &PreparedReplaySource<'_>,
    ) -> Result<PreparedCheckpointOffer> {
        let base = self.open_replay_base(binding, image).await?;
        let (prefix, capsule) = ReplayPrefix::decode(&base.bytes)?;
        prefix.require_source(source.database, source.application, prefix.cut)?;
        self.offer(&prefix, source, binding, capsule).await
    }

    async fn offer(
        &self, prefix: &ReplayPrefix, source: &PreparedReplaySource<'_>, binding: [u8; 32], capsule: &[u8],
    ) -> Result<PreparedCheckpointOffer> {
        let context = Context::CustodyValue { binding };
        let key = rtdb_crypt::open(source.keys.as_ref(), source.database, context, capsule).await?;
        if key.generation.number != prefix.state.generation { return Err(invalid_backup()); }
        let capsule = rtdb_crypt::seal(self.keys.as_ref(), self.generation, context, &key.bytes).await?;
        Ok(PreparedCheckpointOffer {
            generation: self.generation, image: prefix.image.clone(), binding, cut: prefix.state.cut, capsule,
        })
    }

    pub async fn replay_sealed_tail(
        &self, binding: [u8; 32], image: &[u8], source: &SalvageSource<'_>, sealed: SignedApplicationCut,
        prefix_metadata: &[u8],
    ) -> Result<Option<(PortableBackup, PreparedRecoveryBackup)>> {
        Ok(self.replay_bounded_tail(binding, image, source, sealed, prefix_metadata, None, None).await?
            .map(|(package, backup, _)| (package, backup)))
    }

    pub async fn replay_bounded_tail(
        &self, binding: [u8; 32], image: &[u8], source: &SalvageSource<'_>, sealed: SignedApplicationCut,
        prefix_metadata: &[u8], budget: Option<PreparedDelta>, attachments: Option<&PreparedAttachments>,
    ) -> Result<Option<(PortableBackup, PreparedRecoveryBackup, PreparedDelta)>> {
        let base = self.open_replay_base(binding, image).await?;
        let (prefix, capsule) = ReplayPrefix::decode(&base.bytes)?;
        let replay = PreparedReplaySource {
            database: source.database,
            application: ApplicationStream { stream: source.stream, anchor: source.journal.anchor() },
            scope: source.activation_scope,
            keys: source.kms.clone(),
        };
        prefix.require_source(replay.database, replay.application, sealed)?;
        let record_count = sealed.through.0.checked_sub(prefix.cut.through.0).ok_or_else(source_conflict)?;
        if budget.is_some_and(|budget| record_count > budget.records) { return Ok(None); }
        match source.journal.retained_prefix(source.stream).await {
            Ok(view) if view.floor == prefix.retained_floor
                && (view.head == sealed.through || budget.is_some() && view.head > sealed.through) => (),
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
        let Some(tail) = read_range(source, prefix.retained_floor, from, sealed.through, budget.map(|budget| budget.bytes)).await? else {
            return Ok(None);
        };
        let records = tail.records.iter().map(|(at, bytes)| (*at, bytes.as_ref())).collect::<Vec<_>>();
        let (restore, state, pages, suffix) = match self.replay(&prefix, &replay, binding, capsule, cut, &records, budget.map(|budget| budget.bytes)).await {
            Ok(Some(replayed)) => replayed,
            Ok(None) => return Ok(None),
            Err(error) if generation_unavailable(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
        let mut payload = replay_base_digest(image, attachments)?.to_vec();
        restore.append_tail(&mut payload)?;
        let source_tail_bytes = records.iter().map(|(_, bytes)| bytes.len()).sum::<usize>();
        let usage = PreparedDelta { records: record_count, bytes: source_tail_bytes.max(restore.tail.len()) as u64, objects: 0 };
        if budget.is_some_and(|budget| !budget.covers(usage)) { return Ok(None); }
        let body = if let Some(attachments) = attachments {
            attachments.require_sources(&prefix.files)?;
            files::archive_prefix(&payload, 0)?
        } else {
            let mut body = files::archive_prefix(&payload, prefix.files.len())?;
            for key in &prefix.files {
                let id: ObjectId = key.parse()?;
                let Some(receipt) = self.lookup(id).await? else { return Ok(None); };
                if body.len() + receipt.len() > PortableBackup::MAX_BYTES { return Ok(None); }
                files::append_archive_file(&mut body, id, Attachment::Prepared(&receipt))?;
            }
            body
        };
        replay.keys.check_readable(Generation { database: replay.database, number: prefix.state.generation }).await?;
        let cut_basis = state.index().head();
        let mut proof = Vec::new();
        write_frame(&mut proof, prefix_metadata)?;
        proof.extend_from_slice(&suffix.to_bytes().map_err(|_| invalid_backup())?);
        let package = match PortableBackup::seal(
            self.keys.as_ref(), self.generation, cut_basis, sealed.through, &proof, BackupFormat::PreparedTail, &body,
        ).await {
            Ok(package) => package,
            Err(error) if error.code == "rtdb/backup-size" => return Ok(None),
            Err(error) => return Err(error),
        };
        let (_, files) = ArchivedFiles::parse(Plaintext { generation: self.generation, bytes: body.into() }, replay.database)?;
        if attachments.is_none() { prefix.require_files(&files)?; }
        let mut backup = self.assemble(&package.0, &suffix, state, files, restore, pages).await?;
        backup.prepared_attachments = attachments.cloned();
        tracing::info!(target: "rtdb::recovery", stream = ?source.stream, base_lsn = prefix.cut.through.0,
            sealed_lsn = sealed.through.0, replayed_records = records.len(), certificate_bytes = suffix.certificate_bytes(),
            replay_base_bytes = prefix.image.bytes, source_tail_bytes, tail_package_bytes = package.0.len(),
            "Replayed prepared recovery tail");
        Ok(Some((package, PreparedRecoveryBackup { suffix, backup }, usage)))
    }

    pub async fn open_sealed_tail(
        &self, binding: [u8; 32], image: &[u8], application: ApplicationStream<'_>, bytes: &[u8],
        expected_prefix: &[u8], attachments: Option<&PreparedAttachments>,
    ) -> Result<PreparedRecoveryBackup> {
        require_durable_custody(self.keys.as_ref())?;
        let header = BackupHeader::parse(bytes)?;
        let (metadata, suffix) = PreparedRecoveryBackup::read_lineage(header.proof)?;
        let cut = suffix.cut();
        if header.format != BackupFormat::PreparedTail || metadata != expected_prefix
            || cut.stream() != application.stream || cut.end() != header.through_lsn
        {
            return Err(invalid_backup());
        }
        suffix.verify(application.anchor).map_err(|_| source_conflict())?;
        let base = self.open_replay_base(binding, image).await?;
        let (prefix, _) = ReplayPrefix::decode(&base.bytes)?;
        let source = Uuid::from_bytes(header.cut.basis.incarnation());
        prefix.require_source(source, application, signed_cut(cut))?;
        if suffix.prefix() != &prefix.frontier { return Err(invalid_backup()); }
        let plaintext = rtdb_crypt::open(self.keys.as_ref(), self.generation.database,
            backup_context(header.context), header.ciphertext).await?;
        if plaintext.generation != self.generation { return Err(invalid_backup()); }
        let (payload, files) = ArchivedFiles::parse(plaintext, source)?;
        if let Some(attachments) = attachments {
            attachments.require_sources(&prefix.files)?;
            if !files.is_empty() { return Err(invalid_backup()); }
        } else {
            prefix.require_files(&files)?;
            for (source_file, attachment) in files.entries() {
                let Attachment::Prepared(receipt) = attachment else { return Err(invalid_backup()); };
                self.destination(source_file, receipt).await?;
            }
        }
        let (digest, replay_bytes) = files.as_bytes()[payload].split_first_chunk::<32>().ok_or_else(invalid_backup)?;
        if *digest != replay_base_digest(image, attachments)? { return Err(invalid_backup()); }
        let restore = PreparedRestore::decode_tail(RestoreBase {
            image: prefix.image, binding, from: next(prefix.cut.through)?, state: prefix.state,
        }, replay_bytes)?;
        let (state, pages) = self.fold_restore(&restore, cut.end(), BTreeSet::new()).await?.ok_or_else(invalid_backup)?;
        if state.index().head() != header.cut { return Err(invalid_backup()); }
        let mut backup = self.assemble(bytes, &suffix, state, files, restore, pages).await?;
        backup.prepared_attachments = attachments.cloned();
        Ok(PreparedRecoveryBackup { suffix, backup })
    }

    async fn replay(
        &self, prefix: &ReplayPrefix, source: &PreparedReplaySource<'_>, binding: [u8; 32],
        capsule: &[u8], cut: AuthenticatedCut, records: &[(Lsn, &[u8])], byte_limit: Option<u64>,
    ) -> Result<Option<(PreparedRestore, TransactState, Option<PreparedSourcePages>, HistorySuffix)>> {
        let from = next(prefix.cut.through)?;
        let mut digests = Vec::with_capacity(records.len());
        let mut tail = Vec::new();
        let mut receipts = BTreeSet::new();
        for (index, &(at, bytes)) in records.iter().enumerate() {
            if at.0.checked_sub(from.0) != Some(index as u64) { return Err(invalid_backup()); }
            let entry = Stream::decode_record(source.keys.as_ref(), source.database, source.scope, at, bytes).await?;
            if !replays_over_prepared_base(&entry.record)?
                || byte_limit.is_some() && !matches!(&entry.record, Record::Tx { .. } | Record::Lease { .. } | Record::WriterRelease { .. })
            {
                return Ok(None);
            }
            if prefix.image.pages.is_some() {
                if !replays_over_prepared_pages(&entry.record, prefix.state.cut.basis.position())? { return Ok(None); }
                if let Record::Tx { payload, .. } = &entry.record {
                    let TransactionRecord::Tx(tx) = TransactionRecord::decode(payload)? else { return Err(invalid_backup()); };
                    if !receipts.insert(CheckpointKey::Receipt(None, tx.receipt().key.clone())) { return Err(source_conflict()); }
                }
            }
            if entry.generation != prefix.state.generation { return Err(source_conflict()); }
            digests.push((entry.epoch, Sha256::digest(bytes).into()));
            tail.extend_from_slice(&entry.epoch.0.to_be_bytes());
            write_frame(&mut tail, &entry.record.encode()?)?;
            let limit = if prefix.image.pages.is_some() { MAX_PREPARED_TAIL_BYTES } else { PortableBackup::MAX_BYTES };
            if tail.len() > limit || byte_limit.is_some_and(|limit| tail.len() as u64 > limit) { return Ok(None); }
        }
        let suffix = HistorySuffix::new(cut, prefix.frontier.clone(), digests);
        suffix.verify(source.application.anchor).map_err(|_| source_conflict())?;
        let offer = self.offer(prefix, source, binding, capsule).await?;
        let restore = PreparedRestore {
            base: RestoreBase { image: offer.image.clone(), binding, from, state: prefix.state.clone() },
            destination_capsule: offer.capsule.clone(), tail,
        };
        let Some((transactions, pages)) = self.fold_restore(&restore, suffix.cut().end(), receipts).await? else {
            return Ok(None);
        };
        Ok(Some((restore, transactions, pages, suffix)))
    }

    async fn fold_restore(
        &self, restore: &PreparedRestore, through: Lsn, receipts: BTreeSet<CheckpointKey>,
    ) -> Result<Option<(TransactState, Option<PreparedSourcePages>)>> {
        let offer = restore.checkpoint_offer(self.generation);
        let (base, pages) = if let Some(pages) = &offer.image.pages {
            let memory = MemoryBudget::new(PortableBackup::MAX_BYTES);
            let charge = memory.reserve(pages.catalog.len().saturating_add(restore.tail.len()).saturating_mul(8).saturating_add(4096))?;
            let (catalog, reader, _, _) = offer.open_pages(Arc::clone(self.store), self.keys.as_ref(), &memory).await?;
            let keys = receipts.into_iter().collect::<Vec<_>>();
            if !keys.is_empty() && !reader.lookup(&keys, &memory).await?.is_empty() { return Err(source_conflict()); }
            (TransactState::for_point_decision(catalog, None), Some(PreparedSourcePages { reader, memory, _charge: charge }))
        } else {
            (offer.transactions(self.store.as_ref(), self.keys.as_ref(), self.checkpoints).await?, None)
        };
        let transactions = restore.fold_tail(base, through)?.transactions;
        if restore.is_paged() && !transactions.index().can_overlay_sql_checkpoint(restore.base.state.cut.basis) {
            return Ok(None);
        }
        Ok(Some((transactions, pages)))
    }

}

impl PreparedImage {
    fn object(&self, generation: Generation) -> Result<ObjectId> {
        let object: ObjectId = self.object.parse()?;
        if object.database != generation.database || object.kind != rtdb_format::journal::ObjectKind::File
            || self.bytes == 0 || self.bytes > PortableBackup::MAX_BYTES + 4096
        {
            return Err(invalid_backup());
        }
        Ok(object)
    }

    async fn read(&self, store: &dyn ObjectStore, keys: &dyn Kms, generation: Generation) -> Result<Plaintext> {
        let read = read_observed_file(store, keys, self.object(generation)?, self.bytes, self.version.as_ref()).await?;
        if read.generation != generation { return Err(invalid_backup()); }
        tracing::info!(target: "rtdb::recovery", checkpoint = %self.object, bytes = self.bytes, "Read prepared checkpoint image");
        Ok(read)
    }

    async fn observe(&self, object: ObjectId, store: &dyn ObjectStore) -> Result<Option<PhysicalObjectVersion>> {
        let key = ObjectKey::new(object.to_string())?;
        let observed = store.observe_head(&key).await?;
        if observed.version != self.version || observed.value.size != self.bytes as u64 { return Err(invalid_backup()); }
        Ok(observed.version)
    }
}

struct PreparedPack {
    key: DataKey,
    pages: PreparedPages,
    bytes: Bytes,
    _charge: Option<Arc<MemoryReservation>>,
}

async fn build_prepared_pages(transactions: &TransactState, database: Uuid) -> Result<Option<PreparedPack>> {
    let index = transactions.index();
    if !index.can_publish_sql_checkpoint() || index.has_store_writer_fence() || index.store_history_floor() != 0
        || index.last_store_reading().is_some() || transactions.require_authenticated_portable_checkpoint().is_err()
    {
        return Ok(None);
    }
    let mut catalog = Vec::new();
    ciborium::into_writer(&index.sql_checkpoint_catalog(), &mut catalog).map_err(|_| invalid_backup())?;
    if catalog.len() > MAX_PREPARED_CATALOG_BYTES { return Ok(None); }
    let memory = MemoryBudget::new(PortableBackup::MAX_BYTES);
    let runs = match RunPack::build_in(index, *database.as_bytes(), 0, &memory).await {
        Err(error) if error.is(AnomalyKind::ResourceExhausted) => None,
        result => result?,
    };
    if let Some(runs) = runs
        && let Some(pack) = encode_prepared_pages(transactions, &catalog, Some(runs), &memory)?
    {
        return Ok(Some(pack));
    }
    encode_prepared_pages(transactions, &catalog, None, &memory)
}

fn encode_prepared_pages(
    transactions: &TransactState, catalog: &[u8], runs: Option<RunPack>, memory: &Arc<MemoryBudget>,
) -> Result<Option<PreparedPack>> {
    let mut key = DataKey::new([0; 32]);
    SystemRandom::new().fill(key.as_mut()).map_err(|_| invalid_backup())?;
    let cipher = Cipher::new(&key[..])?;
    let recovery = runs.as_ref().and_then(|runs| runs.recovery_index.as_ref()).unwrap_or_else(|| transactions.index());
    let packed = (|| {
        let mut writer = Builder::new(&cipher, memory)?;
        let control = transactions.split_checkpoint(recovery, |key, value| writer.push(key, value))?;
        writer.finish(&control)
    })();
    let (directory, writer) = match packed {
        Err(error) if error.is(AnomalyKind::ResourceExhausted) => return Ok(None),
        result => result?,
    };
    let run_length = runs.as_ref().map_or(0, |runs| runs.ciphertext.len());
    if !prepared_pack_fits(&directory, run_length as u64) { return Ok(None); }
    let mut pages = PreparedPages { directory: directory.encode_to_vec(), catalog: catalog.to_vec(), sql: None };
    let Some(runs) = runs else { return Ok(Some(PreparedPack { key, pages, bytes: writer, _charge: None })); };
    if runs.metadata.len() > MAX_PREPARED_SQL_DESCRIPTOR_BYTES { return Ok(None); }
    let compressed = zstd::bulk::compress(&runs.metadata, 1).map_err(|_| invalid_backup())?;
    let descriptor = cipher.seal(PREPARED_SQL_DESCRIPTOR_DOMAIN, &compressed)?;
    if descriptor.len() > MAX_PREPARED_SQL_DESCRIPTOR_BYTES { return Ok(None); }
    pages.sql = Some(PreparedSql {
        descriptor: descriptor.to_vec(), descriptor_bytes: runs.metadata.len(), shared_rows: runs.recovery_index.is_some(),
    });
    let length = writer.len() + run_length;
    let Some(charge) = memory.try_reserve(length) else { return Ok(None); };
    let mut bytes = Vec::with_capacity(length);
    bytes.extend_from_slice(&writer);
    bytes.extend_from_slice(&runs.ciphertext);
    Ok(Some(PreparedPack { key, pages, bytes: bytes.into(), _charge: Some(charge) }))
}

fn prepared_pack_fits(directory: &Directory, run_length: u64) -> bool {
    directory.length().max(directory.decode_limit()).saturating_add(run_length) <= PortableBackup::MAX_BYTES as u64
}

fn rebase_cut(cut: BranchCut, database: Uuid) -> BranchCut {
    BranchCut { basis: Basis::new(*database.as_bytes(), cut.basis.position()), ..cut }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RestoreBase {
    image: PreparedImage,
    binding: [u8; 32],
    from: Lsn,
    state: ReplayState,
}

pub(crate) struct PreparedRestore {
    base: RestoreBase,
    destination_capsule: Vec<u8>,
    tail: Vec<u8>,
}

pub(in crate::multi) struct PreparedProjection {
    pub(crate) cut: BranchCut,
    pub(crate) transactions: TransactState,
    pub(in crate::multi) reader: Arc<Reader>,
    pub(in crate::multi) runs: Option<SqlRunView>,
    pub(in crate::multi) changes: BTreeMap<TableRef, BTreeSet<EntityId>>,
    pub(crate) charge: Arc<MemoryReservation>,
}

impl PreparedRestore {
    pub(crate) fn is_paged(&self) -> bool { self.base.image.pages.is_some() }

    fn offer(&self, generation: Generation, source: BackupSource) -> Result<PreparedCheckpointOffer> {
        if self.base.state.cut.basis.incarnation() != source.cut.basis.incarnation()
            || source.cut.basis.incarnation() == *generation.database.as_bytes()
            || self.base.state.cut.basis.position() > source.cut.basis.position()
        {
            return Err(invalid_backup());
        }
        Ok(self.checkpoint_offer(generation))
    }

    fn checkpoint_offer(&self, generation: Generation) -> PreparedCheckpointOffer {
        PreparedCheckpointOffer {
            generation, image: self.base.image.clone(), binding: self.base.binding,
            cut: self.base.state.cut, capsule: self.destination_capsule.clone(),
        }
    }

    pub(crate) async fn staged_transactions(
        &self, store: &dyn ObjectStore, kms: &dyn Kms, generation: Generation, source: BackupSource,
    ) -> Result<TransactState> {
        let offer = self.offer(generation, source)?;
        let pages = offer.image.pages.as_ref().ok_or_else(invalid_backup)?;
        let (directory, catalog) = pages.open(&offer.image, offer.cut)?;
        directory.check()?;
        offer.open_key(kms).await?;
        offer.image.observe(offer.image.object(generation)?, store).await?;
        self.restore_transactions(TransactState::for_point_decision(catalog, None), generation, source)
    }

    pub(in crate::multi) async fn project(
        &self, store: Arc<dyn ObjectStore>, kms: &dyn Kms, generation: Generation, source: BackupSource,
        memory: &Arc<MemoryBudget>,
    ) -> Result<PreparedProjection> {
        let pages = self.base.image.pages.as_ref().ok_or_else(invalid_backup)?;
        let accounted_bytes = pages.catalog.len().saturating_add(self.tail.len());
        let charge = memory.reserve(accounted_bytes.saturating_mul(8).saturating_add(4096))?;
        let offer = self.offer(generation, source)?;
        let (catalog, reader, key, writer_length) = offer.open_pages(Arc::clone(&store), kms, memory).await?;
        let cut = rebase_cut(offer.cut, generation.database);
        let state = self.fold_tail(TransactState::for_point_decision(catalog, None), source.through_lsn)?;
        let mut changes = BTreeMap::<TableRef, BTreeSet<EntityId>>::new();
        let (groups, _) = state.retained_effects();
        for group in groups {
            for effect in &group.effects {
                if let BranchEffect::Write { table, event, .. } = effect {
                    changes.entry(table.clone()).or_default().insert(event.id.clone());
                }
            }
        }
        let transactions = self.verify_and_rebase(state.transactions, generation, source)?;
        let runs = pages.sql.as_ref().map(|sql| {
            let (descriptor, _descriptor_charge) = sql.open(&Cipher::new(&key[..])?, memory)?;
            let length = offer.image.bytes as u64;
            let object = RunObject {
                id: offer.image.object(generation)?, range: writer_length..length, length, version: offer.image.version.clone(),
            };
            SqlRunView::open_prepared(&descriptor, cut, object, store, memory)
        }).transpose();
        let runs = match runs {
            Ok(runs) => runs,
            Err(error) if error.is(AnomalyKind::ResourceExhausted) => None,
            Err(error) => return Err(error),
        };
        tracing::info!(target: "rtdb::recovery", bytes = accounted_bytes, "Opened prepared writer catalog");
        Ok(PreparedProjection { cut, transactions, reader: Arc::new(reader.for_incarnation(*generation.database.as_bytes())),
            runs, changes, charge })
    }

    pub(crate) fn encode(&self, generation: Generation) -> Result<(ObjectId, Vec<u8>)> {
        let mut encoded = Vec::new();
        write_frame(&mut encoded, &serde_json::to_vec(&self.base).map_err(|_| invalid_backup())?)?;
        self.append_tail(&mut encoded)?;
        Ok((self.base.image.object(generation)?, encoded))
    }

    fn append_tail(&self, bytes: &mut Vec<u8>) -> Result<()> {
        write_frame(bytes, &self.destination_capsule)?;
        bytes.extend_from_slice(&self.tail);
        Ok(())
    }

    pub(crate) fn decode(bytes: &[u8], base: ObjectId, generation: Generation) -> Result<Self> {
        let (descriptor, rest) = take_frame(bytes)?;
        let descriptor: RestoreBase = serde_json::from_slice(descriptor).map_err(|_| invalid_backup())?;
        if descriptor.image.object(generation)? != base { return Err(invalid_backup()); }
        Self::decode_tail(descriptor, rest)
    }

    fn decode_tail(base: RestoreBase, rest: &[u8]) -> Result<Self> {
        let (capsule, tail) = take_frame(rest)?;
        if base.from.0 < 2 || base.state.generation == 0 || capsule.is_empty()
            || tail.len() > if base.image.pages.is_some() { MAX_PREPARED_TAIL_BYTES } else { PortableBackup::MAX_BYTES }
        {
            return Err(invalid_backup());
        }
        Ok(Self { base, destination_capsule: capsule.to_vec(), tail: tail.to_vec() })
    }

    fn fold_tail(&self, transactions: TransactState, through: Lsn) -> Result<Committed> {
        let RestoreBase { from, state, .. } = &self.base;
        let mut committed = Committed::empty_for(Uuid::from_bytes(state.cut.basis.incarnation()), *from);
        committed.transactions = transactions;
        committed.epoch = state.epoch;
        committed.generation = state.generation;
        committed.lease = state.lease;
        committed.released = state.released;
        committed.coordinates.offset = state.position_offset;
        committed.store_purge_floor = state.store_purge_floor;
        let mut tail = self.tail.as_slice();
        while !tail.is_empty() {
            let at = next(committed.head)?;
            if at > through { return Err(invalid_backup()); }
            let (epoch, rest) = tail.split_first_chunk::<8>().ok_or_else(invalid_backup)?;
            let (bytes, rest) = take_frame(rest)?;
            let record = Record::decode(bytes)?;
            if !replays_over_prepared_base(&record)? || self.is_paged() && !replays_over_prepared_pages(&record, state.cut.basis.position())? {
                return Err(invalid_backup());
            }
            committed.apply(at, Entry { epoch: Epoch(u64::from_be_bytes(*epoch)), generation: state.generation, record },
                retained_charge(bytes.len(), false))?;
            tail = rest;
        }
        if committed.head != through { return Err(invalid_backup()); }
        Ok(committed)
    }

    pub(crate) async fn reopen(
        &self, store: &dyn ObjectStore, kms: &dyn Kms, generation: Generation, source: BackupSource,
        checkpoints: Option<&PreparedCheckpointCache>,
    ) -> Result<TransactState> {
        let offer = self.offer(generation, source)?;
        let base = offer.transactions(store, kms, checkpoints).await?;
        let restored = self.restore_transactions(base, generation, source)?;
        tracing::info!(target: "rtdb::recovery", checkpoint = %offer.image.object, "Folded full prepared checkpoint");
        Ok(restored)
    }

    fn restore_transactions(&self, base: TransactState, generation: Generation, source: BackupSource) -> Result<TransactState> {
        let state = self.fold_tail(base, source.through_lsn)?;
        self.verify_and_rebase(state.transactions, generation, source)
    }

    fn verify_and_rebase(&self, mut state: TransactState, generation: Generation, source: BackupSource) -> Result<TransactState> {
        if state.index().head() != source.cut
            || self.is_paged() && !state.index().can_overlay_sql_checkpoint(self.base.state.cut.basis)
        {
            return Err(invalid_backup());
        }
        state.normalize_portable_receipts();
        state.require_authenticated_portable_checkpoint()?;
        state.restore_in(*generation.database.as_bytes())?;
        Ok(state)
    }

    pub(crate) async fn observe_version(
        &self, base: ObjectId, store: &dyn ObjectStore, holds: Option<&dyn ObjectVersionHold>,
    ) -> Result<PhysicalObjectVersion> {
        let key = ObjectKey::new(base.to_string())?;
        let version = self.base.image.observe(base, store).await?.ok_or_else(invalid_backup)?;
        if let Some(holds) = holds { holds.require_held(&key, &version).await?; }
        Ok(version)
    }
}

impl VerifiedBackup {
    pub async fn prepared_object_versions(&self, prepared: &PreparedBackupFiles<'_>) -> Result<(PhysicalObjectVersion, Vec<PhysicalObjectVersion>)> {
        let restore = self.prepared_restore.as_ref().ok_or_else(invalid_backup)?;
        if self.custody_generation != prepared.generation { return Err(invalid_backup()); }
        let base = restore.base.image.object(prepared.generation)?;
        let image = restore.observe_version(base, prepared.store.as_ref(), None).await?;
        let mut versions = Vec::new();
        if let Some(attachments) = &self.prepared_attachments {
            versions.extend(attachments.versions().cloned());
        }
        for (source, attachment) in self.files.iter().flat_map(|files| files.entries()) {
            let Attachment::Prepared(receipt) = attachment else { return Err(invalid_backup()); };
            let (_, version) = prepared.destination(source, receipt).await?;
            versions.push(version);
        }
        versions.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        Ok((image, versions))
    }
}

fn replay_base_digest(image: &[u8], attachments: Option<&PreparedAttachments>) -> Result<[u8; 32]> {
    let image_digest = Sha256::digest(image);
    let Some(attachments) = attachments else { return Ok(image_digest.into()); };
    let catalog = serde_json::to_vec(attachments).map_err(|_| invalid_backup())?;
    Ok(Sha256::new().chain_update(b"rtdb.recovery.held-attachments/v1\0")
        .chain_update(image_digest).chain_update(&catalog).finalize().into())
}

impl PreparedBackupFiles<'_> {
    async fn assemble(
        &self, bytes: &[u8], suffix: &HistorySuffix, mut transactions: TransactState, files: ArchivedFiles,
        restore: PreparedRestore, pages: Option<PreparedSourcePages>,
    ) -> Result<VerifiedBackup> {
        let source = BackupSource {
            cut: transactions.index().head(), through_lsn: suffix.cut().end(),
            authentication: BackupAuthentication { signed_source: signed_cut(suffix.cut()), signed_installation: None, page_custody: None, page_keys_unreadable_by: None },
        };
        transactions.normalize_portable_receipts();
        let files = (!files.is_empty()).then_some(files);
        let mut backup = VerifiedBackup::assemble(
            source, Sha256::digest(bytes).into(), transactions, files, self.keys.clone(), self.generation,
        ).await?;
        backup.prepared_restore = Some(restore);
        backup.prepared_pages = pages;
        Ok(backup)
    }
}

impl ReplayPrefix {
    fn require_source(&self, database: Uuid, application: ApplicationStream<'_>, sealed: SignedApplicationCut) -> Result<()> {
        if sealed.journal != application.anchor.journal().0 || sealed.stream != application.stream
            || self.cut.journal != sealed.journal || self.cut.stream != sealed.stream
            || self.cut.through > sealed.through || self.state.cut.basis.incarnation() != *database.as_bytes()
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

    fn decode(bytes: &[u8]) -> Result<(Self, &[u8])> {
        let (length, rest) = bytes.split_first_chunk::<4>().ok_or_else(invalid_backup)?;
        let (metadata, capsule) = rest.split_at_checked(u32::from_be_bytes(*length) as usize).ok_or_else(invalid_backup)?;
        let prefix: Self = serde_json::from_slice(metadata).map_err(|_| invalid_backup())?;
        if !prefix.cut.valid() || prefix.retained_floor == Lsn(0) || prefix.retained_floor > prefix.cut.through
            || prefix.state.generation == 0 || capsule.is_empty()
            || prefix.frontier.end() != prefix.cut.through || prefix.frontier.root() != Ok(prefix.cut.root)
        {
            return Err(invalid_backup());
        }
        Ok((prefix, capsule))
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

fn replays_over_prepared_pages(record: &Record, base_position: u64) -> Result<bool> {
    Ok(match record {
        Record::Tx { payload, objects } if objects.is_empty() => {
            let TransactionRecord::Tx(tx) = TransactionRecord::decode(payload)? else { return Ok(false); };
            is_clear_main_write(&tx)
        }
        Record::RankedCatalog(catalog) => catalog.position >= base_position,
        Record::Lease { .. } | Record::WriterRelease { .. } => true,
        _ => false,
    })
}

fn is_clear_main_write(tx: &ResolvedTransact) -> bool {
    tx.immediate_clear_cut().is_some() && tx.effects().iter().all(|effect| {
        matches!(effect, rtdb_index::branches::BranchEffect::Write { branch, event, .. }
            if branch == MAIN_BRANCH && event.image.as_ref().is_none_or(|image| {
                image.custody_group.is_none() && image.custody_payload.is_none()
            }))
    })
}

async fn read_certified_range(
    source: &SalvageSource<'_>, archive: &HistoryArchive, floor: Lsn, start: Lsn, end: Lsn,
) -> Result<Option<Retained>> {
    let Some(retained) = read_range(source, floor, start, end, None).await? else { return Ok(None); };
    retained.check_leaves(archive)?;
    Ok(Some(retained))
}

async fn read_range(
    source: &SalvageSource<'_>, floor: Lsn, start: Lsn, end: Lsn, byte_limit: Option<u64>,
) -> Result<Option<Retained>> {
    let mut retained = Retained { floor: start, records: Vec::new() };
    let mut from = start;
    let mut bytes = 0u64;
    while from <= end {
        let mut page = match source.journal.read(source.stream, from, 128, Duration::ZERO).await {
            Ok(page) if page.floor == floor && page.head >= end => page,
            Ok(_) | Err(JournalError::Trimmed { .. } | JournalError::Unavailable | JournalError::NotFound) => return Ok(None),
            Err(error) => return Err(journal_error(error)),
        };
        page.records.retain(|(at, _)| *at <= end);
        if let Some(limit) = byte_limit {
            bytes = page.records.iter().fold(bytes, |total, record| total.saturating_add(record.1.len() as u64));
            if bytes > limit { return Ok(None); }
        }
        retained.extend(start, end, page.records, end)?;
        from = Lsn(start.0.checked_add(retained.records.len() as u64).ok_or_else(invalid_backup)?);
    }
    Ok(Some(retained))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::journal::{ObjectKind, RankedCatalog};

    #[test]
    fn prepared_replay_falls_back_when_ranked_catalog_needs_an_earlier_cut() {
        let manifest = ObjectId { database: Uuid::nil(), kind: ObjectKind::Manifest, epoch: 1, seq: 1, digest: [0; 32] };
        let ranked = Record::RankedCatalog(RankedCatalog { manifest, position: 11, system_time: 12, key_generation: 1 });
        assert!(replays_over_prepared_base(&ranked).unwrap());
        assert!(replays_over_prepared_pages(&ranked, 11).unwrap());
        assert!(!replays_over_prepared_pages(&ranked, 12).unwrap());
    }
}
