use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, Mutex},
};

use rtdb_format::journal::{Checkpoint, Hold, ObjectId, ObjectKind, Record, StoreHoldChange};
use rtdb_index::branches::{BranchCut, BranchEffect, BranchIndex};
use rtdb_index::branches::store::{KeyRange, closure_fence::{check_unapplied_closures, needs_closure_check}};
use rtdb_index::branches::store::watch::{StoreEffectScope, StoreWatchIndex, store_key};
use rtdb_store::{ObjectStore, Reachability, VerifiedManifest, read_manifest};
use rtdb_stream_journal::{Epoch, HistoricalPublishedCut, JournalError, Lsn, Page, ReplayBookmark, RetainedPrefix, WriterGrant, history::{GrantHistory, HistorySuffixVerifier}};
use rtdb_tx::transact::{Receipt, TransactState, TransactionRecord};
use rtdb_types::{Anomaly, MemoryBudget, MemoryReservation, Result, Timestamp, dst_trace, rtdb_v1::Basis};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::journal::{Entry, Stream, journal_error, journal_head_regressed, journal_record_regressed, next, replay_order};
use crate::multi::{hold::Holds, sql_checkpoint::RecoveryRuns, store_hold::StoreHolds};

mod change_history;
mod effect_prefix;
use change_history::ChangeHistoryCoverage;

const ROTATING_CHECKPOINT: u8 = 1;
const RESTORED_HISTORY: u8 = 2;
const CHECKPOINT_SOURCE: u8 = 4;
/// The transaction state uses the current CBOR encoding.
const BINARY_STATE: u8 = 8;
const PORTABLE_BACKUP_SOURCE: u8 = 16;
const PORTABLE_FILE_INDEX: u8 = 32;
const STORE_PURGE_FLOOR: u8 = 64;
const SHARED_SQL_ROWS: u8 = 128;

fn checkpoint_decoder() -> &'static tokio::sync::Semaphore {
    static DECODER: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();
    DECODER.get_or_init(|| {
        let cpus = std::thread::available_parallelism().map_or(1, usize::from);
        tokio::sync::Semaphore::new((cpus / 2).max(1))
    })
}

pub struct AppliedEffects {
    pub cut: BranchCut,
    pub previous: BranchCut,
    pub effects: Vec<BranchEffect>,
}

impl AppliedEffects {
    pub fn store_keys(&self) -> impl Iterator<Item = &[u8]> {
        self.effects.iter().filter_map(|effect| match effect {
            BranchEffect::Write { branch, table, event } => store_key(StoreEffectScope::Write(branch), table, &event.id),
            BranchEffect::Erase { branch, table, id } => {
                store_key(StoreEffectScope::Erase(branch.as_deref()), table, id)
            }
            _ => None,
        })
    }
}

pub struct ChangeHistory<'a> {
    pub index: &'a BranchIndex,
    pub after_floor: u64,
    pub through: u64,
    pub generation: u64,
    pub groups: &'a [AppliedEffects],
    pub store_touches: &'a StoreWatchIndex,
    pub now: Timestamp,
}

#[derive(Default)]
struct RetainedEffects {
    groups: Vec<AppliedEffects>,
    store_touches: StoreWatchIndex,
}

impl RetainedEffects {
    fn push(&mut self, group: AppliedEffects) {
        self.store_touches.record_group(group.store_keys(), group.cut.basis.position());
        self.groups.push(group);
    }

    fn trim_before(&mut self, position: u64) {
        let trimmed = effect_prefix::evicted_prefix(&self.groups, position, |group| group.cut.basis.position());
        for group in self.groups.drain(..trimmed) {
            self.store_touches.forget_group(group.store_keys(), group.cut.basis.position());
        }
    }
}

/// A restored history occupies the positions before the new stream's suffix.
#[derive(Clone, Copy, Default)]
pub(crate) struct JournalCoordinates {
    pub(crate) offset: u64,
    pub(crate) origin: Option<RestoreOrigin>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct RestoreOrigin {
    pub(crate) digest: [u8; 32],
    pub(crate) through: u64,
    pub(crate) source: Option<CheckpointSource>,
    pub(crate) backup: Option<BackupSource>,
    pub(crate) portable_file_index: Option<ObjectId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BackupSource {
    pub(crate) cut: BranchCut,
    pub(crate) through_lsn: Lsn,
    pub(crate) authentication: BackupAuthentication,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BackupAuthentication {
    pub(crate) signed_source: rtdb_lineage::SignedApplicationCut,
    pub(crate) signed_installation: Option<rtdb_lineage::SignedInstallationAnchor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) page_custody: Option<[u8; 32]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) page_keys_unreadable_by: Option<i64>,
}

/// The original ordered pin and cut, authenticated by the source manifest and retained by the destination.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckpointSource {
    pub cut: BranchCut,
    pub pin: Uuid,
}

impl JournalCoordinates {
    pub(crate) fn position(self, lsn: Lsn) -> Result<u64> {
        self.offset.checked_add(lsn.0).ok_or_else(|| invalid("The journal position overflows the basis"))
    }

    pub(crate) fn lsn(self, position: u64) -> Result<Lsn> {
        position.checked_sub(self.offset).map(Lsn)
            .ok_or_else(|| invalid("The basis precedes the journal suffix"))
    }
}

pub(crate) struct CheckpointControl<'a> {
    pub(crate) cut: BranchCut,
    pub(crate) coordinates: JournalCoordinates,
    pub(crate) until: i64,
    store_purge_floor: u64,
    shared_rows: bool,
    rotating: bool,
    pub(crate) bytes: &'a [u8],
}

impl<'a> CheckpointControl<'a> {
    pub(crate) fn decode(
        stream: &Stream, lsn: Lsn, checkpoint: &Checkpoint, deferred: bool, mut coordinates: JournalCoordinates,
        files: &[ObjectId], payload: &'a [u8],
    ) -> Result<Self> {
        let (header, mut bytes) = payload
            .split_first_chunk::<25>()
            .ok_or_else(|| invalid("The checkpoint image has no basis"))?;
        let position = u64::from_be_bytes(header[..8].try_into().unwrap());
        let system_time = Timestamp(i64::from_be_bytes(header[8..16].try_into().unwrap()));
        let until = i64::from_be_bytes(header[16..24].try_into().unwrap());
        let flags = header[24];
        let known_flags = ROTATING_CHECKPOINT | RESTORED_HISTORY | CHECKPOINT_SOURCE | BINARY_STATE
            | PORTABLE_BACKUP_SOURCE | PORTABLE_FILE_INDEX | STORE_PURGE_FLOOR | SHARED_SQL_ROWS;
        if flags & BINARY_STATE == 0 || flags & !known_flags != 0
            || flags & (CHECKPOINT_SOURCE | PORTABLE_BACKUP_SOURCE) != 0 && flags & RESTORED_HISTORY == 0
            || flags & (CHECKPOINT_SOURCE | PORTABLE_BACKUP_SOURCE) == (CHECKPOINT_SOURCE | PORTABLE_BACKUP_SOURCE)
            || flags & PORTABLE_FILE_INDEX != 0 && flags & PORTABLE_BACKUP_SOURCE == 0
            || flags & SHARED_SQL_ROWS != 0 && (flags & ROTATING_CHECKPOINT != 0 || checkpoint.restore)
        {
            return Err(invalid("The checkpoint has an unknown generation marker"));
        }
        if flags & RESTORED_HISTORY != 0 {
            let (offset, rest) = bytes.split_first_chunk::<8>().ok_or_else(|| invalid("The checkpoint has no restoration offset"))?;
            let (digest, rest) = rest.split_first_chunk::<32>().ok_or_else(|| invalid("The checkpoint has no restoration identity"))?;
            let (through, rest) = rest.split_first_chunk::<8>().ok_or_else(|| invalid("The checkpoint has no restoration cut"))?;
            let through = u64::from_be_bytes(*through);
            let (source, rest) = if flags & CHECKPOINT_SOURCE != 0 {
                let (basis, rest) = rest.split_first_chunk::<24>().ok_or_else(|| invalid("The checkpoint has no source basis"))?;
                let (time, rest) = rest.split_first_chunk::<8>().ok_or_else(|| invalid("The checkpoint has no source system time"))?;
                let (pin, rest) = rest.split_first_chunk::<16>().ok_or_else(|| invalid("The checkpoint has no source pin"))?;
                let basis = Basis::from_bytes(basis)?;
                let time = Timestamp(i64::from_be_bytes(*time));
                let pin = Uuid::from_bytes(*pin);
                if pin.is_nil() || basis.incarnation() == *stream.database.as_bytes()
                    || basis.position() != through || checkpoint.restore && time != system_time
                {
                    return Err(invalid("The source pin does not match the restored cut"));
                }
                (Some(CheckpointSource { cut: BranchCut { basis, system_time: time }, pin }), rest)
            } else {
                (None, rest)
            };
            let (backup, rest) = if flags & PORTABLE_BACKUP_SOURCE != 0 {
                let (basis, rest) = rest.split_first_chunk::<24>().ok_or_else(|| invalid("The checkpoint has no backup basis"))?;
                let (time, rest) = rest.split_first_chunk::<8>().ok_or_else(|| invalid("The checkpoint has no backup system time"))?;
                let (source_lsn, rest) = rest.split_first_chunk::<8>().ok_or_else(|| invalid("The checkpoint has no backup source LSN"))?;
                let basis = Basis::from_bytes(basis)?;
                let time = Timestamp(i64::from_be_bytes(*time));
                let through_lsn = Lsn(u64::from_be_bytes(*source_lsn));
                if basis.incarnation() == [0; 16] || basis.incarnation() == *stream.database.as_bytes()
                    || basis.position() != through || through_lsn.0 == 0 || checkpoint.restore && time != system_time
                {
                    return Err(invalid("The backup source does not match the restored cut"));
                }
                let (length, rest) = rest.split_first_chunk::<2>()
                    .ok_or_else(|| invalid("The checkpoint has no signed backup length"))?;
                let (encoded, rest) = rest.split_at_checked(u16::from_be_bytes(*length) as usize)
                    .ok_or_else(|| invalid("The checkpoint has no signed backup"))?;
                let authentication: BackupAuthentication = serde_json::from_slice(encoded)
                    .map_err(|_| invalid("The checkpoint has an invalid signed backup"))?;
                let journal = stream.history.as_ref().map(|history| history.anchor().journal().0)
                    .or_else(|| stream.verified_archive.as_ref().map(|archive| archive.cut().journal().0));
                let anchor = authentication.signed_installation
                    .ok_or_else(|| invalid("The backup has no signed installation anchor"))?;
                let cut = authentication.signed_source;
                if !cut.valid() || cut.through != through_lsn || !anchor.valid()
                    || anchor.stream != stream.id || journal != Some(anchor.journal)
                    || anchor.position > lsn || checkpoint.restore && anchor.position != lsn
                {
                    return Err(invalid("The signed backup does not match the restored cut"));
                }
                (Some(BackupSource { cut: BranchCut { basis, system_time: time }, through_lsn, authentication }), rest)
            } else {
                (None, rest)
            };
            let (portable_file_index, rest) = if flags & PORTABLE_FILE_INDEX != 0 {
                let (length, rest) = rest.split_first_chunk::<2>()
                    .ok_or_else(|| invalid("The checkpoint has no portable file index length"))?;
                let (key, rest) = rest.split_at_checked(u16::from_be_bytes(*length) as usize)
                    .ok_or_else(|| invalid("The checkpoint has no portable file index"))?;
                let index: ObjectId = std::str::from_utf8(key)
                    .map_err(|_| invalid("The checkpoint has an invalid portable file index"))?.parse()?;
                if index.database != stream.database || index.epoch > checkpoint.manifest.epoch
                    || index.kind != ObjectKind::File || !files.contains(&index)
                {
                    return Err(invalid("The portable file index is outside the checkpoint closure"));
                }
                (Some(index), rest)
            } else {
                (None, rest)
            };
            coordinates = JournalCoordinates {
                offset: u64::from_be_bytes(*offset),
                origin: Some(RestoreOrigin { digest: *digest, through, source, backup, portable_file_index }),
            };
            bytes = rest;
        } else if checkpoint.restore {
            return Err(invalid("The restored checkpoint has no origin"));
        }
        let store_purge_floor = if flags & STORE_PURGE_FLOOR != 0 {
            let (floor, rest) = bytes.split_first_chunk::<8>()
                .ok_or_else(|| invalid("The checkpoint has no store purge floor"))?;
            let floor = u64::from_be_bytes(*floor);
            if checkpoint.restore || floor == 0 || floor > position {
                return Err(invalid("The store purge floor is outside its checkpoint history"));
            }
            bytes = rest;
            floor
        } else {
            0
        };
        let rotating = flags & ROTATING_CHECKPOINT != 0;
        if rotating {
            if checkpoint.restore { return Err(invalid("A restored checkpoint cannot stage a rotation")); }
            if deferred { return Err(invalid("A deferred checkpoint cannot stage a rotation")); }
        }
        if checkpoint.recovery_operation.is_some() && coordinates.origin.and_then(|origin| origin.backup).is_none() {
            return Err(invalid("Recovery custody requires a signed portable restore"));
        }
        if position > coordinates.position(Lsn(checkpoint.through))?
            || coordinates.origin.is_some_and(|origin| {
                origin.through > position || (checkpoint.restore && origin.through != position)
            })
        {
            return Err(invalid("The checkpoint image extends past its cut"));
        }
        let expected = BranchCut {
            basis: Basis::new(*stream.database.as_bytes(), position),
            system_time,
        };
        Ok(Self {
            cut: expected, coordinates, until, store_purge_floor, shared_rows: flags & SHARED_SQL_ROWS != 0, rotating, bytes,
        })
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Rotation {
    pub(crate) cut: Lsn,
    pub(crate) generation: u64,
    pub(crate) committed: bool,
    pub(crate) retirement: Option<RetirementObservation>,
    pub(crate) retirement_armed: bool,
}

#[derive(Clone, Copy)]
pub(crate) struct RetirementObservation {
    pub(crate) observed_at: i64,
    pub(crate) unreadable_by: Option<i64>,
}

/// Why a replay stopped short of the position it was asked to reach.
pub(crate) enum ReplayError {
    /// The journal moved backwards (`rtdb/journal-regressed`): it ends below
    /// what this process applied, or holds another record at an applied position.
    Regressed(Anomaly),
    /// `resume` is the longest prefix replay had fully applied, which a later
    /// replay continues from instead of starting over.
    Failed { error: Anomaly, resume: Option<Box<Committed>> },
}

impl ReplayError {
    pub(crate) fn anomaly(self) -> Anomaly {
        match self {
            Self::Regressed(error) | Self::Failed { error, .. } => error,
        }
    }

    fn failed(error: Anomaly, resume: Option<Committed>) -> Self {
        // A state with no records was never seeded from the journal.
        let resume = resume.filter(|state| !state.records.is_empty()).map(Box::new);
        Self::Failed { error, resume }
    }
}

/// Verified manifest summaries without their checkpoint payloads, by object.
/// Manifests are immutable and named by their ciphertext digest, so a summary
/// never goes stale. Reachability reads them instead of the object store.
///
/// Each kept summary holds a reservation of its bytes from the memory budget
/// the database is opened with; a summary the budget has no room for, or any
/// summary before a budget is set, is not kept and is read again when needed.
/// Each closure also drops the summaries it no longer reached.
pub(crate) type ManifestCache = SummaryCache<VerifiedManifest>;

pub(crate) struct SummaryCache<T>(Mutex<Summaries<T>>);

struct Summaries<T> {
    budget: Option<Arc<MemoryBudget>>,
    entries: BTreeMap<ObjectId, Summary<T>>,
    inserted: u64,
}

struct Summary<T> {
    stamp: u64,
    summary: Arc<T>,
    _charge: Arc<MemoryReservation>,
}

impl<T> Default for SummaryCache<T> {
    fn default() -> Self {
        Self(Mutex::new(Summaries { budget: None, entries: BTreeMap::new(), inserted: 0 }))
    }
}

impl<T> SummaryCache<T> {
    /// Charges every summary kept from now on to `budget`.
    pub(crate) fn charge_to(&self, budget: Arc<MemoryBudget>) {
        self.0.lock().expect("manifest cache").budget = Some(budget);
    }

    fn get(&self, id: ObjectId) -> Option<Arc<T>> {
        self.0.lock().expect("manifest cache").entries.get(&id).map(|entry| Arc::clone(&entry.summary))
    }

    fn insert_as(&self, id: ObjectId, summary: T, bytes: usize) -> Arc<T> {
        let summary = Arc::new(summary);
        let mut cache = self.0.lock().expect("manifest cache");
        cache.inserted += 1;
        let stamp = cache.inserted;
        // Release a replaced entry's charge before admitting the new one.
        cache.entries.remove(&id);
        if let Some(charge) = cache.budget.as_ref().and_then(|budget| budget.try_reserve(bytes)) {
            cache.entries.insert(id, Summary { stamp, summary: Arc::clone(&summary), _charge: charge });
        }
        summary
    }

    /// Marks the start of a closure, for [`Self::retain_reached`].
    fn mark(&self) -> u64 {
        self.0.lock().expect("manifest cache").inserted
    }

    /// Keeps the summaries a closure started at `mark` reached, and every
    /// summary inserted after it, which a newer closure may need.
    fn retain_reached(&self, mark: u64, reached: &BTreeMap<ObjectId, Arc<T>>) {
        self.0.lock().expect("manifest cache").entries
            .retain(|id, entry| entry.stamp > mark || reached.contains_key(id));
    }
}

impl ManifestCache {
    pub(crate) fn insert(&self, manifest: VerifiedManifest) -> Arc<VerifiedManifest> {
        let contents = manifest.contents();
        let bytes = std::mem::size_of::<VerifiedManifest>()
            + std::mem::size_of::<(ObjectId, Summary<VerifiedManifest>)>()
            + contents.files.capacity() * std::mem::size_of::<ObjectId>()
            + contents.pins.capacity() * std::mem::size_of::<rtdb_format::journal::Pin>();
        self.insert_as(manifest.id(), manifest, bytes)
    }
}

/// The retained records reachability reads, captured as data so a writer can
/// resolve them without holding its database.
#[derive(Clone)]
pub(crate) struct ClosureInputs {
    base: Option<Checkpoint>,
    records: Vec<Record>,
}

impl ClosureInputs {
    pub(crate) fn without_ranked_catalogues(mut self) -> Self {
        self.records.retain(|record| !matches!(record, Record::RankedCatalog(_)));
        self
    }

    pub(crate) async fn resolve(&self, stream: &Stream, store: &dyn ObjectStore, epoch: Epoch) -> Result<Reachability> {
        closure(stream, store, epoch, self.base.as_ref(), &self.records).await
    }
}

/// The checkpoint a replay installed before its first retained record, and
/// the position of the record that announced it. A classic base is announced
/// at the floor. A deferred base is announced later in the retained suffix
/// and covers exactly the records before the floor.
#[derive(Clone)]
pub(crate) struct ReplayBase {
    pub(crate) announced: Lsn,
    pub(crate) checkpoint: Checkpoint,
}

pub(crate) struct VerifiedCheckpoint {
    pub(crate) manifest: VerifiedManifest,
    pub(crate) checkpoint: Checkpoint,
}

impl VerifiedCheckpoint {
    pub(crate) async fn open(
        database: Uuid, store: &dyn ObjectStore, kms: &dyn rtdb_crypt::Kms, checkpoint: &Checkpoint,
    ) -> Result<Self> {
        if checkpoint.manifest.database != database {
            return Err(invalid("The manifest does not belong to the retained checkpoint"));
        }
        let manifest = read_manifest(store, kms, checkpoint.manifest).await?;
        if manifest.generation.number != checkpoint.key_generation {
            return Err(invalid("The manifest does not belong to the retained checkpoint"));
        }
        let contents = manifest.contents();
        if let Some(base) = &contents.recovery_base
            && (!checkpoint.restore || contents.sql.is_some() || !contents.pins.is_empty()
                || !contents.store_holds.is_empty() || !contents.journal_holds.is_empty()
                || (base.object.epoch, base.object.seq) >= (checkpoint.manifest.epoch, checkpoint.manifest.seq)
                || contents.files.contains(&base.object))
        {
            return Err(invalid("The recovery base does not belong to this restored checkpoint"));
        }
        Ok(Self { manifest, checkpoint: checkpoint.clone() })
    }

    pub(crate) fn prepared_restore(
        &self, control: &CheckpointControl<'_>,
    ) -> Result<Option<(crate::multi::PreparedRestore, BackupSource)>> {
        let Some(base) = &self.manifest.contents().recovery_base else { return Ok(None); };
        if !control.bytes.is_empty() {
            return Err(invalid("The recovery base does not belong to this restored checkpoint"));
        }
        let source = control.coordinates.origin.and_then(|origin| origin.backup)
            .ok_or_else(|| invalid("The recovery base does not have a signed source"))?;
        let restore = crate::multi::PreparedRestore::decode(&base.replay, base.object, self.manifest.generation)?;
        Ok(Some((restore, source)))
    }
}

#[derive(Default)]
pub(crate) struct ReplayTrace(VecDeque<(Lsn, [u8; 32])>);

impl ReplayTrace {
    pub(crate) fn applied(&mut self, at: Lsn, digest: [u8; 32]) {
        if !dst_trace::enabled() { return; }
        if self.0.len() == 256 { self.0.pop_front(); }
        self.0.push_back((at, digest));
    }

    pub(crate) fn observe(
        &self, stream: &Stream, base: &ReplayBase, epoch: Epoch, floor: Lsn, through: Lsn, store_position: u64, route: &str,
    ) {
        let Some(first) = base.checkpoint.through.checked_add(1) else { return };
        let tail = self.0.iter().filter(|(at, _)| (first..=through.0).contains(&at.0));
        if !tail.clone().map(|(at, _)| at.0).eq(first..=through.0) { return; }
        let Some(digest) = tail.clone().find_map(|(at, digest)| (*at == base.announced).then_some(*digest)) else { return };
        let records = tail.map(|(position, hash)| serde_json::json!({
            "position": position.0, "payload_sha256": dst_trace::hex(hash),
        })).collect::<Vec<_>>();
        CheckpointTrace {
            stream, base, epoch, floor, through, store_position, digest,
        }.record("recovery_checkpoint", Some((route, records)));
    }
}

pub(crate) struct CheckpointTrace<'a> {
    pub(crate) stream: &'a Stream,
    pub(crate) base: &'a ReplayBase,
    pub(crate) epoch: Epoch,
    pub(crate) floor: Lsn,
    pub(crate) through: Lsn,
    pub(crate) store_position: u64,
    pub(crate) digest: [u8; 32],
}

impl CheckpointTrace<'_> {
    pub(crate) fn record(&self, event: &'static str, replay: Option<(&str, Vec<serde_json::Value>)>) {
        dst_trace::record(event, || {
            let mut fields = serde_json::json!({
                "stream_id": format!("{:032x}", self.stream.id.0),
                "incarnation": self.stream.database.simple().to_string(),
                "epoch": self.epoch.0,
                "checkpoint_epoch": self.base.checkpoint.manifest.epoch,
                "checkpoint_position": self.base.announced.0,
                "checkpoint_payload_sha256": dst_trace::hex(&self.digest),
                "covered_position": self.base.checkpoint.through,
                "covered_store_position": self.store_position,
                "floor": self.floor.0,
                "tail_first": self.base.checkpoint.through + 1,
                "tail_through": self.through.0,
            });
            if let Some((route, records)) = replay {
                fields["route"] = route.into();
                fields["tail"] = records.into();
            }
            fields
        });
    }
}

fn store_delivery_expired() -> Anomaly {
    Anomaly::new(rtdb_types::AnomalyCategory::NotFound, "rtdb/cursor-expired",
        "The requested basis precedes the retained store history")
}

pub(crate) struct Committed {
    pub(crate) transactions: TransactState,
    pub(crate) floor: Lsn,
    pub(crate) journal_floor: Lsn,
    pub(crate) projected: bool,
    pub(crate) base: Option<ReplayBase>,
    pub(crate) latest_checkpoint: Option<ReplayBase>,
    pub(crate) checkpoint_suffix_bytes: u64,
    pub(crate) head: Lsn,
    pub(crate) epoch: Epoch,
    pub(crate) generation: u64,
    pub(crate) lease: Option<(Epoch, i64)>,
    pub(crate) released: Option<Epoch>,
    pub(crate) retired: Option<(Lsn, i64)>,
    pub(crate) records: Vec<Record>,
    record_charges: VecDeque<u64>,
    retained_bytes: u64,
    retained_bytes_complete: bool,
    effects: RetainedEffects,
    pub(crate) rotation: Option<Rotation>,
    pub(crate) coordinates: JournalCoordinates,
    pub(crate) store_purge_floor: u64,
    pub(crate) store_holds: StoreHolds,
    /// The journal holds with no `Unhold` yet, which bound every trim (P7).
    pub(crate) holds: Holds,
    pub(crate) checkpointed_store_history_floor: u64,
    /// The digest of the journal bytes at `head`, when this state read them.
    tail: Option<[u8; 32]>,
    /// The authenticated historical cut `(end, root)` whose full prefix through `head` this state verified.
    verified_cut: Option<(Lsn, [u8; 32])>,
    pub(crate) replay_trace: ReplayTrace,
}

/// For historical replay, every payload, including a checkpoint bookmark, must
/// be part of the one authenticated cut selected before replay began.
#[derive(Clone, Copy)]
struct ReplaySource<'a> {
    stream: &'a Stream,
    historical: Option<&'a HistoricalPublishedCut>,
    grants: Option<&'a GrantHistory>,
    allow_live_pages: bool,
}

impl<'a> ReplaySource<'a> {
    fn live(stream: &'a Stream) -> Self {
        Self { stream, historical: None, grants: None, allow_live_pages: true }
    }

    async fn retained_prefix(self) -> rtdb_stream_journal::Result<Option<RetainedPrefix>> {
        match self.historical {
            Some(cut) => Ok(Some(cut.prefix)),
            None => self.stream.retained_prefix().await,
        }
    }

    async fn read(self, from: Lsn) -> rtdb_stream_journal::Result<Page> {
        match self.historical {
            Some(cut) => {
                if self.allow_live_pages
                    && from >= cut.prefix.floor
                    && from <= cut.prefix.head
                    && let Ok(mut page) = self.stream.read(from).await
                    && page.floor == cut.prefix.floor
                    && page.head >= cut.prefix.head
                    && page.records.first().is_some_and(|(lsn, _)| *lsn == from)
                {
                    page.records.retain(|(lsn, _)| *lsn <= cut.prefix.head);
                    page.head = cut.prefix.head;
                    return Ok(page);
                }
                self.read_historical(cut, from).await
            }
            None => self.stream.read(from).await,
        }
    }

    async fn read_checkpoint(self, at: Lsn) -> rtdb_stream_journal::Result<Page> {
        match self.historical {
            Some(cut) => self.read_historical(cut, at).await,
            None => self.stream.read_checkpoint_record(at).await,
        }
    }

    async fn read_historical(self, cut: &HistoricalPublishedCut, at: Lsn) -> rtdb_stream_journal::Result<Page> {
        let prefix = cut.prefix;
        if at < prefix.floor {
            return Err(JournalError::Trimmed { floor: prefix.floor });
        }
        let records = if at <= prefix.head {
            let journal = self.stream.history.as_ref().ok_or(JournalError::Unavailable)?;
            let (bytes, _) = match journal.read_historical_record(&cut.proof, at).await {
                // Restart the inspection with a new proved cut if the bytes
                // were trimmed after this cut was selected.
                Err(JournalError::Trimmed { .. }) => return Err(JournalError::Unavailable),
                result => result?,
            };
            vec![(at, bytes)]
        } else {
            Vec::new()
        };
        Ok(Page { floor: prefix.floor, records, head: prefix.head })
    }
}

impl Committed {
    /// Certify an unchanged complete prefix without moving it into replay.
    pub(crate) async fn verify_unchanged_head(&self, stream: &Stream) -> Result<bool> {
        if self.projected || !self.retained_bytes_complete || self.tail.is_none() {
            return Ok(false);
        }
        let head = stream.head().await?;
        if head < self.head {
            return Err(journal_head_regressed(head, self.head));
        }
        if head > self.head {
            return Ok(false);
        }
        let page = match stream.read(self.head).await {
            Ok(page) => page,
            Err(JournalError::Trimmed { .. }) => return Ok(false),
            Err(error) => return Err(journal_error(error)),
        };
        if page.head < self.head {
            return Err(journal_head_regressed(page.head, self.head));
        }
        if page.head != self.head || page.floor != self.journal_floor {
            return Ok(false);
        }
        let [(at, bytes)] = page.records.as_slice() else { return Ok(false); };
        if *at != self.head {
            return Ok(false);
        }
        if !self.replayed(stream, *at, bytes).await? {
            return Err(journal_record_regressed(*at));
        }
        Ok(true)
    }

    pub(crate) fn empty(stream: &Stream, floor: Lsn) -> Self {
        Self::empty_for(stream.database, floor)
    }

    pub(crate) fn empty_for(database: Uuid, floor: Lsn) -> Self {
        Self {
            transactions: TransactState::new(*database.as_bytes()),
            floor,
            journal_floor: floor,
            projected: false,
            base: None,
            latest_checkpoint: None,
            checkpoint_suffix_bytes: 0,
            head: Lsn(floor.0 - 1),
            epoch: Epoch(0),
            generation: 1,
            lease: None,
            released: None,
            retired: None,
            records: Vec::new(),
            record_charges: VecDeque::new(),
            retained_bytes: 0,
            retained_bytes_complete: true,
            effects: RetainedEffects::default(),
            rotation: None,
            coordinates: JournalCoordinates::default(),
            store_purge_floor: 0,
            store_holds: StoreHolds::default(),
            holds: Holds::default(),
            checkpointed_store_history_floor: 0,
            tail: None,
            verified_cut: None,
            replay_trace: ReplayTrace::default(),
        }
    }

    pub(crate) async fn read_through(
        stream: &Stream,
        store: &dyn ObjectStore,
        end: Lsn,
        previous: Option<Self>,
    ) -> std::result::Result<Self, ReplayError> {
        if stream.ordered_writer_grants {
            let (cut, previous) = Self::current_grant_history(stream, end, previous).await?;
            return Self::read_historical_to(stream, store, &cut, end, previous, true).await;
        }
        Self::read_through_retained(stream, store, end, previous, None).await
    }

    pub(crate) async fn read_published(
        stream: &Stream, store: &dyn ObjectStore, published: RetainedPrefix, previous: Option<Self>,
    ) -> std::result::Result<Self, ReplayError> {
        let initial_retained = previous.is_none().then_some(published);
        Self::read_through_retained(stream, store, published.head, previous, initial_retained).await
    }

    pub(crate) async fn read_historical(
        stream: &Stream, store: &dyn ObjectStore, cut: &HistoricalPublishedCut, previous: Option<Self>,
    ) -> std::result::Result<Self, ReplayError> {
        Self::read_historical_to(stream, store, cut, cut.prefix.head, previous, false).await
    }

    async fn read_historical_to(
        stream: &Stream, store: &dyn ObjectStore, cut: &HistoricalPublishedCut, end: Lsn,
        mut previous: Option<Self>, allow_live_pages: bool,
    ) -> std::result::Result<Self, ReplayError> {
        if cut.proof.stream() != stream.id || cut.proof.end() != cut.prefix.head {
            return Err(ReplayError::failed(journal_error(JournalError::Corrupted), previous));
        }
        let Some(journal) = &stream.history else {
            return Err(ReplayError::failed(journal_error(JournalError::Unavailable), previous));
        };
        let grants = match cut.proof.verified_grant_history(journal.anchor()) {
            Ok(grants) => grants,
            Err(_) => return Err(ReplayError::failed(journal_error(JournalError::Corrupted), previous)),
        };
        if grants.is_closed() && let Some(funding) = &stream.writer_funding {
            funding.observe_close();
        }
        let cut_identity = (cut.proof.end(), cut.proof.root());
        if allow_live_pages
            && end == cut.prefix.head
            && let Some(mut state) = previous.take_if(|state| {
                !state.projected
                    && state.retained_bytes_complete
                    && state.head == cut.proof.end()
                    && state.journal_floor == cut.prefix.floor
                    && state.verified_cut == Some(cut_identity)
            })
        {
            if let Some(grant) = grants.tip() {
                state.apply_writer_grant(grant);
            }
            state.holds.discard_trimmed(state.journal_floor);
            return Ok(state);
        }
        let source = ReplaySource { stream, historical: Some(cut), grants: Some(&grants), allow_live_pages };
        let mut state = Self::replay_source(source, store, end, previous, None).await?;
        if state.head == cut.proof.end() {
            state.verified_cut = Some(cut_identity);
        }
        Ok(state)
    }

    async fn current_grant_history(stream: &Stream, minimum: Lsn, previous: Option<Self>)
        -> std::result::Result<(HistoricalPublishedCut, Option<Self>), ReplayError>
    {
        let Some(journal) = &stream.history else {
            return Err(ReplayError::failed(journal_error(JournalError::Unavailable), previous));
        };
        let cut = match journal.historical_published_cut(stream.id).await {
            Ok(cut) if cut.prefix.head >= minimum => cut,
            Ok(_) => return Err(ReplayError::failed(journal_error(JournalError::Unavailable), previous)),
            Err(error) => return Err(ReplayError::failed(journal_error(error), previous)),
        };
        Ok((cut, previous))
    }

    pub(crate) fn apply_writer_grant(&mut self, grant: WriterGrant) {
        if grant.holder.is_none() {
            self.lease = None;
            self.released = (grant.generation.0 != 0).then_some(grant.generation);
        } else if let Some(expires) = grant.expires {
            self.lease = Some((grant.generation, expires));
            self.released = grant.release.map(|_| grant.generation);
        } else if grant.release.is_some() {
            self.released = Some(grant.generation);
        }
    }

    pub(crate) async fn read_head(
        stream: &Stream, store: &dyn ObjectStore, previous: Option<Self>, project: bool,
    ) -> std::result::Result<Self, ReplayError> {
        if stream.ordered_writer_grants {
            let Some(journal) = &stream.history else {
                return Err(ReplayError::failed(journal_error(JournalError::Unavailable), previous));
            };
            let cut = match journal.historical_published_cut(stream.id).await {
                Ok(cut) => cut,
                Err(error) => return Err(ReplayError::failed(journal_error(error), previous)),
            };
            return Self::read_historical_to(stream, store, &cut, cut.prefix.head, previous, true).await;
        }
        let retained = if previous.is_none() {
            stream.retained_prefix().await.map_err(|error| ReplayError::failed(journal_error(error), None))?
        } else {
            None
        };
        let end = match retained {
            Some(retained) => retained.head,
            None => match stream.head().await {
                Ok(end) => end,
                Err(error) => return Err(ReplayError::failed(error, previous)),
            },
        };
        if project && let Some(prefix) = retained
            && let Some(mark) = prefix.replay.filter(|mark| mark.through.0 >= prefix.floor.0)
            && let Ok(Some(state)) = Self::bookmarked(stream, store, prefix, mark).await
        {
            match Self::read_through_retained(stream, store, end, Some(state), None).await {
                Err(ReplayError::Failed { .. }) => {}
                Ok(mut state) => {
                    if state.projected && state.journal_floor == prefix.floor && state.head == prefix.head
                        && let Some(bytes) = prefix.retained_bytes
                    {
                        state.retained_bytes = bytes;
                        state.retained_bytes_complete = true;
                    }
                    return Ok(state);
                }
                Err(error) => return Err(error),
            }
        }
        Self::read_through_retained(stream, store, end, previous, retained).await
    }

    async fn bookmarked(
        stream: &Stream, store: &dyn ObjectStore, prefix: RetainedPrefix, mark: ReplayBookmark,
    ) -> Result<Option<Self>> {
        let page = stream.read_checkpoint_record(mark.at).await.map_err(journal_error)?;
        let [(at, bytes)] = page.records.as_slice() else { return Ok(None); };
        if *at != mark.at || mark.at > prefix.head || page.head < prefix.head || page.floor != prefix.floor {
            return Ok(None);
        }
        let entry = stream.decode_unproven(mark.at, bytes).await?;
        let Record::Checkpoint(checkpoint) = entry.record else { return Ok(None); };
        if checkpoint.restore || checkpoint.through != mark.through.0
            || checkpoint.key_generation != entry.generation || checkpoint.manifest.epoch != entry.epoch.0
        {
            return Ok(None);
        }
        let mut state = Self::empty(stream, next(mark.through)?);
        state.install_checkpoint(stream, store, mark.at, entry.epoch, &checkpoint).await?;
        if state.rotation.is_some() {
            return Ok(None);
        }
        state.epoch = entry.epoch;
        state.generation = entry.generation;
        state.journal_floor = prefix.floor;
        state.projected = true;
        state.retained_bytes_complete = false;
        state.base = Some(ReplayBase { announced: mark.at, checkpoint });
        Ok(Some(state))
    }

    async fn read_through_retained(
        stream: &Stream, store: &dyn ObjectStore, end: Lsn,
        previous: Option<Self>, retained: Option<RetainedPrefix>,
    ) -> std::result::Result<Self, ReplayError> {
        Self::replay_source(ReplaySource::live(stream), store, end, previous, retained).await
    }

    async fn replay_source(
        source: ReplaySource<'_>, store: &dyn ObjectStore, end: Lsn,
        previous: Option<Self>, retained: Option<RetainedPrefix>,
    ) -> std::result::Result<Self, ReplayError> {
        match Self::read_prefix(source, store, end, previous, retained).await {
            Err(ReplayError::Failed { error, .. })
                if error.is(rtdb_types::AnomalyKind::MissingObject) || error.code == "rtdb.storage/closed" =>
            {
                // A retired manifest may still exist with its read admission
                // closed. Re-anchor at the current authenticated replay base.
                Self::read_prefix(source, store, end, None, None).await
            }
            Err(ReplayError::Failed { error, resume }) if error.code == "rtdb/erased-under-view" => {
                let cut = match find_clean_checkpoint(source, end).await {
                    Ok(Some(cut)) => cut,
                    Ok(None) => return Err(ReplayError::Failed { error, resume }),
                    Err(error) => return Err(ReplayError::Failed { error, resume }),
                };
                Self::read_prefix(source, store, end, Some(Self::empty(source.stream, cut)), None).await
            }
            result => result,
        }
    }

    async fn read_prefix(
        source: ReplaySource<'_>,
        store: &dyn ObjectStore,
        end: Lsn,
        mut previous: Option<Self>,
        mut initial_retained: Option<RetainedPrefix>,
    ) -> std::result::Result<Self, ReplayError> {
        let stream = source.stream;
        if let Some(state) = previous.as_ref().filter(|state| state.head > end) {
            return Err(ReplayError::Regressed(journal_head_regressed(end, state.head)));
        }
        // The first page re-reads the last applied record and checks that it
        // is still there.
        let mut verify = previous.as_ref()
            .filter(|state| !state.records.is_empty())
            .map(|state| state.head);
        let mut from = match verify {
            Some(head) => head,
            None => next(previous.as_ref().map_or(Lsn(0), |state| state.head))
                .map_err(|error| ReplayError::failed(error, previous.take()))?,
        };
        loop {
            let retained = match initial_retained.take() {
                None if previous.is_none() => source.retained_prefix().await
                    .map_err(|error| ReplayError::failed(journal_error(error), None))?,
                retained => retained,
            };
            if let Some(RetainedPrefix { floor, .. }) = retained {
                if floor < from {
                    return Err(ReplayError::failed(journal_error(JournalError::Unavailable), None));
                }
                from = floor;
            }
            let page = match source.read(from).await {
                Ok(page) => page,
                Err(error @ JournalError::Trimmed { floor }) => {
                    match replay_order::after_trim(from.0, verify.map(|at| at.0), end.0, floor.0) {
                        replay_order::TrimProgress::RetainPrefix => {},
                        replay_order::TrimProgress::Restart => previous = None,
                        replay_order::TrimProgress::Unavailable => {
                            return Err(ReplayError::failed(journal_error(error), previous));
                        },
                    }
                    verify = None;
                    from = floor;
                    continue;
                }
                Err(error) => return Err(ReplayError::failed(journal_error(error), previous)),
            };
            if page.floor == Lsn(0) || page.head < Lsn(page.floor.0 - 1) {
                return Err(ReplayError::failed(invalid("The journal page has invalid bounds"), previous));
            }
            if retained.is_some_and(|retained| page.floor > retained.floor) {
                from = page.floor;
                continue;
            }
            if previous
                .as_ref()
                .is_some_and(|state| state.floor < page.floor)
            {
                previous = None;
                verify = None;
                from = page.floor;
                continue;
            }
            let floor = retained.map_or(page.floor, |retained| retained.floor);
            let mut state = previous
                .take()
                .unwrap_or_else(|| Self::empty(stream, floor));
            if state.projected && state.floor == floor {
                state.retained_bytes = state.record_charges.iter().sum();
                state.projected = false;
                state.retained_bytes_complete = true;
            } else if state.journal_floor != floor || !state.projected {
                // Erasure can make records unreadable before their charge is reclaimed.
                state.retained_bytes_complete = state.floor == floor;
            }
            state.journal_floor = floor;
            // Retirement can make a later clean checkpoint the replay start before the journal trims to it.
            if state.awaiting_base() && state.floor == floor {
                let base = if let Some(retained) = retained {
                    read_bookmarked_base(source, &page, floor, retained.checkpoint).await
                } else {
                    find_base(source, &page).await
                };
                match base
                    .map_err(|error| ReplayError::failed(error, None))?
                {
                    BaseSearch::AtFloor => (),
                    BaseSearch::Deferred { announced, epoch, checkpoint } => {
                        state.install_checkpoint(stream, store, announced, epoch, &checkpoint).await
                            .map_err(|error| ReplayError::failed(error, None))?;
                        state.generation = checkpoint.key_generation;
                        state.base = Some(ReplayBase { announced, checkpoint });
                    }
                    BaseSearch::Moved(floor) => {
                        from = floor;
                        continue;
                    }
                }
            }
            let mut records = page.records.into_iter().take_while(|(lsn, _)| *lsn <= end);
            if let Some(at) = verify.take() {
                let Some((lsn, bytes)) = records.next().filter(|(lsn, _)| {
                    replay_order::admits_page_position(page.floor.0, page.head.0, end.0, at.0, lsn.0)
                }) else {
                    return Err(ReplayError::failed(journal_error(JournalError::Unavailable), Some(state)));
                };
                match state.replayed(stream, lsn, &bytes).await {
                    Ok(true) => state.tail = Some(Sha256::digest(&bytes).into()),
                    Ok(false) => return Err(ReplayError::Regressed(journal_record_regressed(at))),
                    Err(error) => return Err(ReplayError::failed(error, Some(state))),
                }
            }
            for (lsn, bytes) in records {
                if !replay_order::following(state.head.0).is_some_and(|expected| {
                    replay_order::admits_page_position(page.floor.0, page.head.0, end.0, expected, lsn.0)
                }) {
                    return Err(ReplayError::failed(invalid("The journal page does not supply the next record"), Some(state)));
                }
                let (entry, charge) = match stream.decode_charged(lsn, &bytes).await {
                    Ok(entry) => entry,
                    Err(error) => return Err(ReplayError::failed(error, Some(state))),
                };
                if let Some(grant) = source.grants.and_then(|history| history.before(lsn)) {
                    state.apply_writer_grant(grant);
                }
                // A failed entry may have applied part of itself, so the state
                // is no longer a prefix of the journal.
                state
                    .apply_entry(stream, store, lsn, entry, charge)
                    .await
                    .map_err(|error| ReplayError::failed(error, None))?;
                let digest = Sha256::digest(&bytes).into();
                state.tail = Some(digest);
                state.replay_trace.applied(lsn, digest);
            }
            match replay_order::after_page(from.0, state.head.0, end.0) {
                replay_order::PageProgress::Complete => {
                    if page.head == end {
                        if let Some(grant) = source.grants.and_then(GrantHistory::tip) {
                            state.apply_writer_grant(grant);
                        }
                        state.holds.discard_trimmed(state.journal_floor);
                    }
                    return Ok(state);
                },
                replay_order::PageProgress::Fetch(following) => from = Lsn(following),
                replay_order::PageProgress::Unavailable => {
                    return Err(ReplayError::failed(journal_error(JournalError::Unavailable), Some(state)));
                },
            }
            previous = Some(state);
        }
    }

    pub(crate) fn checkpoint_store_position(&self, base: &ReplayBase) -> Option<u64> {
        let index = self.transactions.index();
        let through = self.coordinates.position(Lsn(base.checkpoint.through.checked_add(1)?)).ok()?;
        let before = Basis::new(index.head().basis.incarnation(), through);
        Some(index.before(before).ok()?.map_or(0, |cut| cut.basis.position()))
    }

    /// Effects are recorded at their committing transaction basis. Control
    /// records beyond it can be trimmed without removing another change.
    pub(crate) fn changes_lost_through(&self, through: Lsn) -> Result<u64> {
        let index = self.transactions.index();
        let first_retained = Basis::new(
            index.head().basis.incarnation(), self.coordinates.position(next(through)?)?,
        );
        Ok(index.before(first_retained)?.map_or(0, |cut| cut.basis.position()))
    }

    pub(crate) fn retained_bytes(&self) -> Option<u64> {
        self.retained_bytes_complete.then_some(self.retained_bytes)
    }

    pub(crate) fn replay_charge_after(&self, through: Lsn) -> Option<(u64, u64)> {
        let start = through.0.checked_add(1)?.checked_sub(self.floor.0)?;
        let records = self.head.0.checked_sub(through.0)?;
        let start = usize::try_from(start).ok()?;
        let charges = self.record_charges.iter().skip(start);
        Some((records, charges.sum()))
    }

    pub(crate) fn retained_records(&self) -> u64 {
        self.head.0.saturating_sub(self.journal_floor.0 - 1)
    }

    pub(crate) fn retained_changes_after(&self) -> Result<u64> {
        let floor = if self.projected { self.journal_floor } else { self.floor };
        Ok(self.changes_lost_through(Lsn(floor.0 - 1))?
            .max(self.coordinates.origin.map_or(0, |origin| origin.through))
            .max(self.store_purge_floor)
            .max(self.transactions.index().store_history_floor()))
    }

    pub(crate) fn change_history_coverage(&self) -> Result<ChangeHistoryCoverage> {
        let retained_after = self.retained_changes_after()?;
        // A projected checkpoint can skip effects the journal still retains.
        let indexed_after = if self.projected {
            self.changes_lost_through(Lsn(self.floor.0 - 1))?
        } else {
            retained_after
        };
        Ok(ChangeHistoryCoverage { retained_after, indexed_after })
    }

    pub(crate) fn retained_effects(&self) -> (&[AppliedEffects], &StoreWatchIndex) {
        (&self.effects.groups, &self.effects.store_touches)
    }

    /// Validate a materialized Store reply against the current journal, without applying its suffix.
    pub(crate) async fn require_retained_store_delivery(&self, stream: &Stream, basis: Basis, ranges: &[KeyRange]) -> Result<()> {
        let index = self.transactions.index();
        let floor = self.store_purge_floor.max(index.store_history_floor());
        if basis.position() < floor {
            return Err(store_delivery_expired());
        }
        index.require_store_closure_ready(ranges)?;
        let check_closures = ranges.iter().any(needs_closure_check);
        let end = stream.head().await?;
        if end < self.head {
            return Err(journal_head_regressed(end, self.head));
        }
        let verify_seed = !self.records.is_empty();
        if end == self.head && !verify_seed {
            return Ok(());
        }
        let from = if verify_seed { self.head } else { next(self.head)? };
        let page = stream.read(from).await.map_err(journal_error)?;
        let mut expected = from;
        for (lsn, bytes) in page.records.into_iter().take_while(|(lsn, _)| *lsn <= end) {
            if lsn != expected {
                return Err(journal_error(JournalError::Unavailable));
            }
            if verify_seed && lsn == self.head {
                if !self.replayed(stream, lsn, &bytes).await? {
                    return Err(journal_record_regressed(self.head));
                }
            } else {
                // This scan admits no transaction effects. Timed transaction
                // sidecars are verified by replay when it applies the prefix.
                match stream.decode_unproven(lsn, &bytes).await?.record {
                    Record::Tx { payload, .. } if check_closures => {
                        if let TransactionRecord::Tx(tx) = TransactionRecord::decode(&payload)? {
                            check_unapplied_closures(tx.effects(), ranges)?;
                        }
                    }
                    Record::StorePurgeFloor { keep_from, .. } | Record::StorePurgeReclaim { keep_from, .. }
                        if basis.position() < keep_from => return Err(store_delivery_expired()),
                    Record::Checkpoint(cut) if cut.restore => return Err(journal_record_regressed(self.head)),
                    Record::DeploymentRetirement { .. } => return Err(Anomaly::new(
                        rtdb_types::AnomalyCategory::NotFound, "rtdb/deployment-retired",
                        "The deployment has permanently closed admission",
                    )),
                    _ => {},
                }
            }
            if lsn == end {
                return Ok(());
            }
            expected = next(lsn)?;
        }
        Err(Anomaly::new(rtdb_types::AnomalyCategory::Unavailable, "rtdb/follower-unavailable",
            "The assigned follower must catch up before it can confirm the Store floor"))
    }

    /// Records the digest of the journal bytes of the record just applied at
    /// the head.
    pub(crate) fn read_back(&mut self, digest: [u8; 32]) {
        self.tail = Some(digest);
    }

    /// Whether `bytes` at `lsn`, the head, are the record this state applied
    /// there.
    async fn replayed(&self, stream: &Stream, lsn: Lsn, bytes: &[u8]) -> Result<bool> {
        if let Some(tail) = self.tail {
            return Ok(<[u8; 32]>::from(Sha256::digest(bytes)) == tail);
        }
        // A state that applied its head without the journal bytes compares
        // the record decoded.
        let entry = stream.decode(lsn, bytes).await?;
        Ok(entry.epoch == self.epoch && entry.generation == self.generation
            && self.records.last() == Some(&entry.record))
    }

    /// A suffix that starts after LSN 1 replays over a checkpoint of the
    /// records before its floor. Until one is installed, no record applies.
    fn awaiting_base(&self) -> bool {
        self.records.is_empty() && self.base.is_none() && self.floor != Lsn(1)
    }

    pub(crate) async fn apply_entry(
        &mut self, stream: &Stream, store: &dyn ObjectStore, lsn: Lsn, entry: Entry, charge: u64,
    ) -> Result<Option<Receipt>> {
        if stream.staging_prepared_restore && self.coordinates.origin.is_some()
            && !matches!(&entry.record, Record::Lease { .. } | Record::WriterRelease { .. })
        {
            return Err(invalid("An unpublished restore accepts only lease and release records"));
        }
        if let Record::Checkpoint(checkpoint) = &entry.record {
            let first = self.records.is_empty() && self.base.is_none();
            if first || checkpoint.restore {
                if checkpoint.restore && (self.transactions.index().head().basis.position() != 0
                    || self.coordinates.origin.is_some() || self.rotation.is_some()
                    || checkpoint.key_generation != self.generation
                    || self.records.iter().any(|record| !record.permits_fresh_restore()))
                {
                    return Err(invalid("Restore requires a fresh deployment"));
                }
                self.install_checkpoint(stream, store, lsn, entry.epoch, checkpoint).await?;
                self.generation = checkpoint.key_generation;
                self.base = Some(ReplayBase { announced: lsn, checkpoint: checkpoint.clone() });
            }
        } else if self.awaiting_base() {
            return Err(invalid("The retained floor does not name a checkpoint"));
        }
        self.apply(lsn, entry, charge)
    }

    pub(crate) fn apply(&mut self, lsn: Lsn, entry: Entry, charge: u64) -> Result<Option<Receipt>> {
        if !replay_order::admits_entry(next(self.head)?.0, lsn.0, self.epoch.0, entry.epoch.0) {
            return Err(invalid("The journal records are out of order"));
        }
        if self.released == Some(entry.epoch) {
            return Err(invalid("A released writer epoch cannot append again"));
        }
        if self.retired.is_some() {
            return Err(invalid("A retired deployment cannot append again"));
        }
        if let Some(rotation) = self.rotation
            && !rotation.committed
            && lsn > rotation.cut
            && !matches!(&entry.record, Record::KeyRotate { .. })
        {
            return Err(invalid("The clean checkpoint is awaiting key rotation"));
        }
        let mut applied = None;
        let previous = self.transactions.index().head();
        let generation = match &entry.record {
            Record::Commissioned => {
                if lsn != Lsn(1) || entry.generation != 1 {
                    return Err(invalid("Commissioning requires the first record of a fresh history"));
                }
                self.generation
            }
            Record::Tx { payload, .. } => {
                let record = TransactionRecord::decode(payload)?;
                if !matches!(&record, TransactionRecord::Tx(_)) {
                    return Err(invalid("A Tx envelope must contain a resolved transaction"));
                }
                applied = self.transactions.apply_with_effects(self.coordinates.position(lsn)?, record)?;
                self.generation
            }
            Record::Settle { tx_lsn } => {
                let offset = tx_lsn
                    .checked_sub(self.floor.0)
                    .and_then(|offset| usize::try_from(offset).ok());
                if !matches!(offset.and_then(|offset| self.records.get(offset)), Some(Record::Tx { .. })) {
                    return Err(invalid("Settle has no retained transaction"));
                }
                applied = self
                    .transactions
                    .apply_with_effects(self.coordinates.position(lsn)?, TransactionRecord::Settle {
                        tx_lsn: self.coordinates.position(Lsn(*tx_lsn))?,
                    })?;
                self.generation
            }
            Record::Refuse { tx_lsn } => {
                applied = self
                    .transactions
                    .apply_with_effects(self.coordinates.position(lsn)?, TransactionRecord::Refuse {
                        tx_lsn: self.coordinates.position(Lsn(*tx_lsn))?,
                    })?;
                self.generation
            }
            Record::Lease { until } => {
                if self
                    .lease
                    .is_some_and(|(epoch, old)| entry.epoch == epoch && *until <= old)
                {
                    return Err(invalid("The writer lease did not advance"));
                }
                self.lease = Some((entry.epoch, *until));
                self.generation
            }
            Record::WriterRelease { lease_until } | Record::HoldingRelease { lease_until, .. } => {
                if self.lease != Some((entry.epoch, *lease_until))
                    || self.transactions.recover_pending().is_some()
                    || self.transactions.pending_erasure().is_some()
                    || self.rotation.is_some_and(|rotation| !rotation.retirement_armed)
                {
                    return Err(invalid("Writer release does not close a settled current lease"));
                }
                if let Record::HoldingRelease { hold, .. } = &entry.record {
                    self.holds.hold(Hold { id: *hold, from: lsn.0, until: None }, lsn.0)?;
                }
                self.lease = None;
                self.released = Some(entry.epoch);
                self.generation
            }
            Record::DeploymentRetirement { lease_until } => {
                if self.lease != Some((entry.epoch, *lease_until))
                    || self.transactions.recover_pending().is_some()
                    || self.transactions.pending_erasure().is_some()
                    || self.rotation.is_some_and(|rotation| !rotation.retirement_armed)
                    || self.transactions.index().has_custody_groups()
                {
                    return Err(invalid("Deployment retirement requires a settled writer and custody closure"));
                }
                self.lease = None;
                self.retired = Some((lsn, *lease_until));
                self.generation
            }
            Record::Checkpoint(checkpoint) => {
                if checkpoint.key_generation != entry.generation
                    || checkpoint.through != self.head.0 && !self.announces_deferred(checkpoint)
                {
                    return Err(invalid(
                        "The checkpoint does not cover the preceding position",
                    ));
                }
                if checkpoint.key_generation != self.generation {
                    if self.generation.checked_add(1) != Some(checkpoint.key_generation) {
                        return Err(invalid("The checkpoint skips a key generation"));
                    }
                    self.rotation = Some(Rotation {
                        cut: lsn,
                        generation: checkpoint.key_generation,
                        committed: false,
                        retirement: None,
                        retirement_armed: false,
                    });
                }
                if !checkpoint.restore && self.latest_checkpoint.as_ref()
                    .is_none_or(|current| checkpoint.through >= current.checkpoint.through)
                {
                    self.checkpoint_suffix_bytes = self.replay_charge_after(Lsn(checkpoint.through))
                        .map_or(0, |(_, bytes)| bytes);
                    self.latest_checkpoint = Some(ReplayBase { announced: lsn, checkpoint: checkpoint.clone() });
                }
                if let Some(hold) = checkpoint.recovery_hold(lsn.0) {
                    if !checkpoint.restore || checkpoint.through.checked_add(1) != Some(lsn.0) {
                        return Err(invalid("Recovery custody requires an exact restore announcement"));
                    }
                    self.holds.hold(hold, lsn.0)?;
                }
                checkpoint.key_generation
            }
            Record::RankedCatalog(catalog) => {
                let cut = BranchCut {
                    basis: Basis::new(previous.basis.incarnation(), catalog.position),
                    system_time: Timestamp(catalog.system_time),
                };
                if catalog.manifest.database.as_bytes() != &previous.basis.incarnation()
                    || catalog.manifest.epoch != entry.epoch.0
                    || self.lease.map(|(epoch, _)| epoch) != Some(entry.epoch)
                    || catalog.key_generation != self.generation
                    || catalog.position == 0
                    || self.transactions.index().exact(cut.basis).ok() != Some(cut)
                    || self.transactions.recover_pending().is_some()
                    || self.transactions.pending_erasure().is_some()
                {
                    return Err(invalid("Ranked catalogue does not cover the current fenced cut"));
                }
                self.generation
            }
            Record::StorePurgeFloor { since, keep_from } | Record::StorePurgeReclaim { since, keep_from, .. } => {
                if let Record::StorePurgeReclaim { clock, .. } = &entry.record
                    && (!clock.covers_census() || self.lease.is_none_or(|(_, until)| clock.lower_bound_micros >= until))
                {
                    return Err(invalid("The Store purge clock is outside its settled writer lease"));
                }
                let reclaim = matches!(&entry.record, Record::StorePurgeReclaim { .. });
                let index = self.transactions.index();
                let advances = *keep_from > self.store_purge_floor || reclaim && *keep_from > index.store_history_floor();
                if !advances
                    || self.lease.map(|(epoch, _)| epoch) != Some(entry.epoch)
                    || entry.generation != self.generation
                    || self.transactions.recover_pending().is_some()
                    || self.transactions.pending_erasure().is_some()
                {
                    return Err(invalid("The store purge floor must advance at a settled writer cut"));
                }
                index.check_store_purge_guards(*since, *keep_from, &[])?;
                index.check_store_purge_branch_retention(*keep_from)?;
                let lower = match &entry.record {
                    Record::StorePurgeReclaim { clock, .. } => clock.lower_bound_micros,
                    _ => i64::MIN,
                };
                self.store_holds.check_floor(*keep_from, lower)?;
                self.store_holds.expire(lower);
                if reclaim {
                    self.transactions.reclaim_store_history(*keep_from);
                }
                self.store_purge_floor = self.store_purge_floor.max(*keep_from);
                self.generation
            }
            Record::StoreHold { change, lower_bound_micros } => {
                if self.lease.is_none_or(|(epoch, until)| epoch != entry.epoch || *lower_bound_micros >= until)
                    || self.generation != entry.generation
                    || self.transactions.recover_pending().is_some()
                    || self.transactions.pending_erasure().is_some()
                {
                    return Err(invalid("A Store hold requires a settled writer and clock"));
                }
                let index = self.transactions.index();
                let hold = match change {
                    StoreHoldChange::Retain(hold) | StoreHoldChange::Release(hold)
                        | StoreHoldChange::DrainedWatch { turn: hold, .. } => hold,
                };
                if hold.basis.incarnation() != index.head().basis.incarnation() {
                    return Err(invalid("A Store hold belongs to another incarnation"));
                }
                if matches!(change, StoreHoldChange::Retain(_)) {
                    if index.has_custody_groups() || index.has_visibility_history() {
                        return Err(invalid("The ordered-bytes store serves only an unlabelled database"));
                    }
                    if hold.basis.position() < self.store_purge_floor.max(index.store_history_floor()) {
                        return Err(store_delivery_expired());
                    }
                    index.exact(hold.basis)?;
                    // A deferred checkpoint may move the current journal
                    // floor after this historical retain and its release.
                    // The serving writer checks change coverage at admission.
                }
                self.store_holds.apply(*change, *lower_bound_micros)?;
                self.generation
            }
            Record::KeyRotate { generation, at } => {
                if *at != self.head.0
                    || !matches!(self.records.last(), Some(Record::Checkpoint(checkpoint))
                    if checkpoint.key_generation == *generation)
                {
                    return Err(invalid("Key rotation must follow its clean checkpoint"));
                }
                let rotation = self
                    .rotation
                    .as_mut()
                    .filter(|rotation| {
                        !rotation.committed
                            && rotation.cut == Lsn(*at)
                            && rotation.generation == *generation
                    })
                    .ok_or_else(|| invalid("Key rotation has no staged checkpoint"))?;
                rotation.committed = true;
                *generation
            }
            Record::KeyRetirement { generation, rotation_lsn, observed_at, unreadable_by, armed } => {
                let rotation = self.rotation.as_mut().filter(|rotation| {
                    rotation.committed
                        && rotation.generation == *generation
                        && rotation.cut.0.checked_add(1) == Some(*rotation_lsn)
                }).ok_or_else(|| invalid("Key retirement does not match an unfenced rotation"))?;
                if unreadable_by.is_some_and(|deadline| deadline < *observed_at) {
                    return Err(invalid("The key retirement deadline precedes the rotation observation"));
                }
                if *armed {
                    let deadline = unreadable_by.ok_or_else(|| invalid("The armed retirement has no deadline"))?;
                    if rotation.retirement_armed || !rotation.retirement.is_some_and(|prior| {
                        prior.observed_at == *observed_at && prior.unreadable_by.is_none_or(|prior| prior == deadline)
                    }) {
                        return Err(invalid("The armed retirement changed the observed deadline"));
                    }
                    rotation.retirement_armed = true;
                    if let Some(basis) = self.transactions.pending_erasure() {
                        self.transactions.arm_erasure(basis, Timestamp(deadline))?;
                    }
                } else {
                    if rotation.retirement.is_some() {
                        return Err(invalid("The rotation already has a retirement observation"));
                    }
                    rotation.retirement = Some(RetirementObservation { observed_at: *observed_at, unreadable_by: *unreadable_by });
                }
                self.generation
            }
            Record::Pin(_) | Record::Unpin { .. } => self.generation,
            Record::Hold(hold) => {
                self.holds.hold(*hold, lsn.0)?;
                self.generation
            }
            Record::Unhold { id } => {
                self.holds.unhold(*id)?;
                self.generation
            }
        };
        if generation != entry.generation {
            return Err(invalid(
                "The journal record uses an unexpected key generation",
            ));
        }
        self.generation = generation;
        self.epoch = entry.epoch;
        self.head = lsn;
        self.tail = None;
        self.verified_cut = None;
        self.records.push(entry.record);
        self.record_charges.push_back(charge);
        self.retained_bytes += charge;
        if self.latest_checkpoint.is_some() {
            self.checkpoint_suffix_bytes += charge;
        }
        let Some(applied) = applied else { return Ok(None) };
        let receipt = applied.receipt;
        if !applied.effects.is_empty() {
            self.effects.push(AppliedEffects {
                cut: BranchCut {
                    basis: receipt.basis,
                    system_time: receipt.system_time,
                },
                previous,
                effects: applied.effects,
            });
        }
        Ok(Some(receipt))
    }

    /// A deferred checkpoint describes a cut before the record that announces
    /// it. The records between stay retained and replay after it, so its cut
    /// must lie in this suffix, in the current key generation, with no
    /// restored history installed after it.
    pub(crate) fn announces_deferred(&self, checkpoint: &Checkpoint) -> bool {
        let Some(first) = checkpoint.through.checked_add(1) else { return false };
        !checkpoint.restore
            && checkpoint.through < self.head.0
            && (first >= self.floor.0 || self.projected && first >= self.journal_floor.0)
            && checkpoint.key_generation == self.generation
            && self.records.get(first.saturating_sub(self.floor.0) as usize..).is_some_and(|after| {
                !after.iter().any(|record| matches!(record,
                    Record::Checkpoint(Checkpoint { restore: true, .. }) | Record::KeyRotate { .. } | Record::KeyRetirement { .. }))
            })
    }

    pub(crate) fn checkpoint_at(&self, announced: Lsn) -> Result<ReplayBase> {
        let index = announced.0.checked_sub(self.floor.0).and_then(|offset| usize::try_from(offset).ok());
        let Some(Record::Checkpoint(checkpoint)) = index.and_then(|index| self.records.get(index)) else {
            return Err(invalid("The journal position does not announce a retained checkpoint"));
        };
        Ok(ReplayBase { announced, checkpoint: checkpoint.clone() })
    }

    pub(crate) fn trim_base(&self, base: ReplayBase) -> Result<ReplayBase> {
        let first = next(Lsn(base.checkpoint.through))?;
        let start = first.0.saturating_sub(self.floor.0) as usize;
        for (offset, record) in self.records.iter().enumerate().skip(start) {
            let announced = Lsn(self.floor.0 + offset as u64);
            if announced >= base.announced {
                break;
            }
            if let Record::Checkpoint(checkpoint) = record
                && checkpoint.through == base.checkpoint.through
            {
                return Ok(ReplayBase { announced, checkpoint: checkpoint.clone() });
            }
        }
        Ok(base)
    }

    pub(crate) fn checkpoint_manifests_through(&self, through: Lsn) -> BTreeSet<ObjectId> {
        let count = through.0.saturating_add(1).saturating_sub(self.floor.0) as usize;
        let manifests = self.records.iter().take(count).filter_map(|record| match record {
            Record::Checkpoint(checkpoint) => Some(checkpoint.manifest),
            _ => None,
        });
        self.base.iter().map(|base| base.checkpoint.manifest).chain(manifests).collect()
    }

    pub(crate) async fn verify_checkpoint_base(stream: &Stream, store: &dyn ObjectStore, base: &ReplayBase) -> Result<()> {
        let mut state = Self::empty(stream, next(Lsn(base.checkpoint.through))?);
        state.install_checkpoint(stream, store, base.announced, Epoch(base.checkpoint.manifest.epoch), &base.checkpoint).await
    }

    /// Installs a checkpoint of every record through `self.head`. A classic or
    /// restored checkpoint is announced at the next position. A deferred base
    /// is announced later and is never rotating or restored.
    async fn install_checkpoint(
        &mut self,
        stream: &Stream,
        store: &dyn ObjectStore,
        lsn: Lsn,
        epoch: Epoch,
        checkpoint: &Checkpoint,
    ) -> Result<()> {
        let first = next(self.head)?;
        let deferred = first != lsn;
        if !replay_order::admits_checkpoint(self.head.0, first.0, checkpoint.through, lsn.0, checkpoint.restore) {
            return Err(invalid("The manifest does not belong to the retained checkpoint"));
        }
        let verified = VerifiedCheckpoint::open(stream.database, store, stream.kms.as_ref(), checkpoint).await?;
        let image = &verified.manifest;
        stream.manifests.insert(image.summary());
        let memory = stream.manifests.0.lock().expect("manifest cache").budget.clone()
            .unwrap_or_else(|| MemoryBudget::new(usize::MAX));
        let load_started = std::time::Instant::now();
        let (state, paged) = if let Some(files) = image.contents().sql {
            crate::multi::sql_checkpoint::require_checkpoint_files(image.id(), files)?;
            if let Some(paged) = crate::multi::sql_checkpoint::read_writer_pages(
                &image.contents().payload, files.state, store, &memory,
            ).await? {
                (None, Some(paged))
            } else {
                let state = rtdb_store::read_file(store, stream.kms.as_ref(), files.state).await?;
                if state.generation != image.generation { return Err(invalid("SQL checkpoint state uses a different generation")); }
                (Some(state), None)
            }
        } else {
            (None, None)
        };
        let paged_control = paged.as_ref().map(|paged| paged.control()).transpose()?;
        let payload = paged_control.as_deref().or_else(|| state.as_ref().map(|state| state.bytes.as_slice()))
            .unwrap_or(&image.contents().payload);
        let state_load_micros = load_started.elapsed().as_micros();
        let control = CheckpointControl::decode(
            stream, lsn, checkpoint, deferred, self.coordinates, &image.contents().files, payload,
        )?;
        let prepared = verified.prepared_restore(&control)?;
        let CheckpointControl { cut: expected, coordinates, until, store_purge_floor, shared_rows, rotating, bytes } = control;
        self.coordinates = coordinates;
        if rotating {
            self.rotation = Some(Rotation {
                cut: lsn,
                generation: checkpoint.key_generation,
                committed: false,
                retirement: None,
                retirement_armed: false,
            });
        }
        let runs_started = std::time::Instant::now();
        let runs = if shared_rows {
            let files = image.contents().sql.ok_or_else(|| invalid("The checkpoint has no recovery runs"))?;
            Some(RecoveryRuns::read(&image.contents().payload, files.runs, expected, store, &memory).await?)
        } else {
            None
        };
        let runs_load_micros = runs_started.elapsed().as_micros();
        let offset = payload.len() - bytes.len();
        let decode_started = std::time::Instant::now();
        self.transactions = if let Some((prepared, source)) = prepared {
            let restored = if stream.staging_prepared_restore && prepared.is_paged() {
                prepared.staged_transactions(store, stream.kms.as_ref(), image.generation, source).await?
            } else {
                prepared.reopen(store, stream.kms.as_ref(), image.generation, source, stream.prepared_checkpoints.as_deref()).await?
            };
            if restored.index().head() != expected { return Err(invalid("The restored replay cut differs from the checkpoint")); }
            restored
        } else if let Some(paged) = paged {
            let control = paged_control.expect("a paged checkpoint has control bytes");
            let permit = checkpoint_decoder().acquire().await.expect("checkpoint decoder stays open");
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                TransactState::restore_paged_checkpoint(&control[offset..], paged.entries(), expected, |index| {
                    match runs {
                        Some(runs) => runs.assemble(index),
                        None => Ok(index),
                    }
                })
            }).await.map_err(|error| invalid(&error.to_string()))??
        } else if let Some(state) = state {
            let permit = checkpoint_decoder().acquire().await.expect("checkpoint decoder stays open");
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                let bytes = &state.bytes[offset..];
                match runs {
                    Some(runs) => TransactState::decode_binary_checkpoint_with_index(bytes, expected, |index| runs.assemble(index)),
                    None => TransactState::decode_binary_checkpoint(bytes, expected),
                }
            }).await.map_err(|error| invalid(&error.to_string()))??
        } else {
            TransactState::decode_binary_checkpoint(bytes, expected)?
        };
        tracing::debug!(target: "rtdb_db::recovery", through = checkpoint.through, state_load_micros, runs_load_micros,
            decode_micros = decode_started.elapsed().as_micros(), "Opened the writer checkpoint");
        let index = self.transactions.index();
        let holds = &image.contents().store_holds;
        if checkpoint.restore && !holds.is_empty() {
            return Err(invalid("A new Store incarnation does not inherit its source reader promises"));
        }
        if !checkpoint.restore && (!self.records.is_empty() || self.base.is_some())
            && *holds != self.store_holds.checkpoint()
        {
            return Err(invalid("The checkpoint does not preserve the settled Store hold inventory"));
        }
        self.checkpointed_store_history_floor = index.store_history_floor();
        self.store_holds = StoreHolds::from_checkpoint(holds, expected.basis,
            store_purge_floor.max(self.checkpointed_store_history_floor))?;
        for hold in holds {
            index.exact(hold.basis)?;
        }
        let journal_holds = &image.contents().journal_holds;
        if checkpoint.restore && !journal_holds.is_empty() {
            return Err(invalid("A restored incarnation has no source journal promises"));
        }
        if !checkpoint.restore && (!self.records.is_empty() || self.base.is_some())
            && *journal_holds != self.holds.checkpoint()
        {
            return Err(invalid("The checkpoint does not preserve the settled journal hold inventory"));
        }
        self.holds = Holds::from_checkpoint(journal_holds, Lsn(checkpoint.through))?;
        self.store_purge_floor = store_purge_floor;
        self.lease = Some((epoch, until));
        Ok(())
    }

    pub(crate) fn checkpoint_payload(
        transactions: &TransactState,
        until: i64,
        rotating: bool,
        coordinates: JournalCoordinates,
    ) -> Result<Vec<u8>> {
        Self::checkpoint_payload_in(transactions, until, rotating, coordinates, 0)
    }

    pub(crate) fn restored_checkpoint_payload(cut: BranchCut, until: i64, coordinates: JournalCoordinates) -> Result<Vec<u8>> {
        Self::encode_checkpoint_payload(cut, &[], until, 0, coordinates, 0)
    }

    pub(crate) fn checkpoint_payload_in(
        transactions: &TransactState,
        until: i64,
        rotating: bool,
        coordinates: JournalCoordinates,
        store_purge_floor: u64,
    ) -> Result<Vec<u8>> {
        Self::encode_checkpoint_payload(
            transactions.index().head(), &transactions.encode_binary_checkpoint()?, until,
            if rotating { ROTATING_CHECKPOINT } else { 0 }, coordinates, store_purge_floor,
        )
    }

    pub(crate) fn paged_checkpoint_payload(
        cut: BranchCut, state: &[u8], until: i64, shared_rows: bool,
        coordinates: JournalCoordinates, store_purge_floor: u64,
    ) -> Result<Vec<u8>> {
        Self::encode_checkpoint_payload(
            cut, state, until, if shared_rows { SHARED_SQL_ROWS } else { 0 },
            coordinates, store_purge_floor,
        )
    }

    fn encode_checkpoint_payload(
        cut: BranchCut, bytes: &[u8], until: i64, format: u8,
        coordinates: JournalCoordinates, store_purge_floor: u64,
    ) -> Result<Vec<u8>> {
        let source = coordinates.origin.and_then(|origin| origin.source);
        let backup = coordinates.origin.and_then(|origin| origin.backup);
        let authentication = backup.map(|backup| {
            if backup.authentication.signed_installation.is_none() {
                return Err(invalid("The backup has no signed installation anchor"));
            }
            serde_json::to_vec(&backup.authentication).map_err(|_| invalid("The backup authentication cannot be encoded"))
        }).transpose()?;
        let portable_file_index = coordinates.origin.and_then(|origin| origin.portable_file_index).map(|id| id.to_string());
        let flags = format | BINARY_STATE
            | if coordinates.origin.is_some() { RESTORED_HISTORY } else { 0 }
            | if source.is_some() { CHECKPOINT_SOURCE } else { 0 }
            | if backup.is_some() { PORTABLE_BACKUP_SOURCE } else { 0 }
            | if portable_file_index.is_some() { PORTABLE_FILE_INDEX } else { 0 }
            | if store_purge_floor != 0 { STORE_PURGE_FLOOR } else { 0 };
        let extra = coordinates.origin.map_or(0, |_| 48) + source.map_or(0, |_| 48) + backup.map_or(0, |_| 40)
            + authentication.as_ref().map_or(0, |value| 2 + value.len())
            + portable_file_index.as_ref().map_or(0, |key| 2 + key.len())
            + if store_purge_floor != 0 { 8 } else { 0 };
        let mut payload = Vec::with_capacity(25 + extra + bytes.len());
        payload.extend_from_slice(&cut.basis.position().to_be_bytes());
        payload.extend_from_slice(&cut.system_time.0.to_be_bytes());
        payload.extend_from_slice(&until.to_be_bytes());
        payload.push(flags);
        if let Some(origin) = coordinates.origin {
            payload.extend_from_slice(&coordinates.offset.to_be_bytes());
            payload.extend_from_slice(&origin.digest);
            payload.extend_from_slice(&origin.through.to_be_bytes());
        }
        if let Some(source) = source {
            payload.extend_from_slice(&source.cut.basis.to_bytes());
            payload.extend_from_slice(&source.cut.system_time.0.to_be_bytes());
            payload.extend_from_slice(source.pin.as_bytes());
        }
        if let Some(backup) = backup {
            payload.extend_from_slice(&backup.cut.basis.to_bytes());
            payload.extend_from_slice(&backup.cut.system_time.0.to_be_bytes());
            payload.extend_from_slice(&backup.through_lsn.0.to_be_bytes());
        }
        if let Some(authentication) = authentication {
            let length = u16::try_from(authentication.len()).map_err(|_| invalid("The backup authentication is too long"))?;
            payload.extend_from_slice(&length.to_be_bytes());
            payload.extend_from_slice(&authentication);
        }
        if let Some(key) = portable_file_index {
            let length = u16::try_from(key.len()).map_err(|_| invalid("The portable file index key is too long"))?;
            payload.extend_from_slice(&length.to_be_bytes());
            payload.extend_from_slice(key.as_bytes());
        }
        if store_purge_floor != 0 {
            payload.extend_from_slice(&store_purge_floor.to_be_bytes());
        }
        payload.extend_from_slice(bytes);
        Ok(payload)
    }

    pub(crate) async fn reachability(
        &self,
        stream: &Stream,
        store: &dyn ObjectStore,
        epoch: Epoch,
    ) -> Result<Reachability> {
        let base = self.base.as_ref().map(|base| &base.checkpoint);
        closure(stream, store, epoch, base, &self.records).await
    }

    /// The base and the retained records reachability reads, without
    /// transaction payloads.
    pub(crate) fn closure_inputs(&self) -> ClosureInputs {
        ClosureInputs {
            base: self.base.as_ref().map(|base| base.checkpoint.clone()),
            records: self.records.iter().filter_map(|record| match record {
                Record::Tx { objects, .. } if objects.is_empty() => None,
                Record::Tx { objects, .. } => Some(Record::Tx { payload: Vec::new(), objects: objects.clone() }),
                Record::Checkpoint(_) | Record::RankedCatalog(_) | Record::Pin(_) | Record::Unpin { .. } => Some(record.clone()),
                _ => None,
            }).collect(),
        }
    }

    /// Adopts an installed replay base and drops any newly trimmed records
    /// without reading the journal or manifest again. The result is the state
    /// a fresh replay from `floor` installs:
    /// the transaction state is unchanged, and the lease, release and rotation
    /// are those the base installs unless a retained record set them.
    pub(crate) fn adopt_checkpoint(&mut self, base: ReplayBase, until: i64, epoch: Epoch, store_history_floor: u64) -> bool {
        let floor = Lsn(base.checkpoint.through + 1);
        let restore = base.checkpoint.restore;
        if floor < self.floor || floor > next(self.head).unwrap_or(self.head) || base.announced < floor
            || (floor == self.floor && self.base.as_ref().is_some_and(|current| current.announced >= base.announced))
            || base.announced > self.head || self.rotation.is_some() || self.retired.is_some()
            || base.checkpoint.key_generation != self.generation
            || !matches!(self.records.get((base.announced.0 - self.floor.0) as usize),
                Some(Record::Checkpoint(announced)) if *announced == base.checkpoint)
        {
            return false;
        }
        let Ok(position) = self.coordinates.position(floor) else { return false };
        let removed = (floor.0 - self.floor.0) as usize;
        if restore && (base.announced != floor || self.head != floor || self.projected
            || self.coordinates.origin.is_none() || self.lease != Some((epoch, until))
            || self.epoch != epoch || base.checkpoint.manifest.epoch != epoch.0
            || !self.records[..removed].iter().all(Record::permits_fresh_restore))
        {
            return false;
        }
        self.records.drain(..removed);
        self.record_charges.drain(..removed);
        self.retained_bytes = self.record_charges.iter().sum();
        self.retained_bytes_complete = true;
        self.projected = false;
        self.effects.trim_before(position);
        self.floor = floor;
        self.journal_floor = floor;
        self.holds.discard_trimmed(floor);
        self.base = Some(base);
        if !restore {
            self.checkpointed_store_history_floor = store_history_floor;
        }
        if !self.records.iter().any(|record| matches!(record, Record::Lease { .. })) {
            self.lease = Some((epoch, until));
        }
        if !self.records.iter().any(|record| matches!(record, Record::WriterRelease { .. } | Record::HoldingRelease { .. })) {
            self.released = None;
        }
        true
    }
}

async fn closure(
    stream: &Stream,
    store: &dyn ObjectStore,
    epoch: Epoch,
    base: Option<&Checkpoint>,
    records: &[Record],
) -> Result<Reachability> {
    let mut roots = BTreeSet::new();
    let mut checkpoints = BTreeSet::new();
    if let Some(checkpoint) = base {
        roots.insert(checkpoint.manifest);
        checkpoints.insert(checkpoint.manifest);
    }
    for record in records {
        match record {
            Record::Tx { objects, .. } => roots.extend(
                objects
                    .iter()
                    .copied()
                    .filter(|id| id.kind == ObjectKind::Manifest),
            ),
            Record::Checkpoint(checkpoint) => {
                roots.insert(checkpoint.manifest);
                checkpoints.insert(checkpoint.manifest);
            }
            Record::RankedCatalog(catalog) => {
                roots.insert(catalog.manifest);
            }
            Record::Pin(pin) => {
                roots.insert(pin.manifest);
            }
            _ => {}
        }
    }
    let mark = stream.manifests.mark();
    let mut manifests = BTreeMap::<ObjectId, Arc<VerifiedManifest>>::new();
    while let Some(id) = roots.pop_first() {
        if manifests.contains_key(&id) {
            continue;
        }
        if id.database != stream.database || id.epoch > epoch.0 {
            return Err(invalid("A manifest is outside the writer scope"));
        }
        let manifest = match stream.manifests.get(id) {
            Some(manifest) => manifest,
            None => stream.manifests.insert(read_manifest(store, stream.kms.as_ref(), id).await?.summary()),
        };
        if checkpoints.contains(&id) {
            roots.extend(manifest.contents().pins.iter().map(|pin| pin.manifest));
        }
        manifests.insert(id, manifest);
    }
    stream.manifests.retain_reached(mark, &manifests);
    Reachability::from_retained(stream.database, epoch.0, base, records, manifests.values().map(Arc::as_ref))
}

enum BaseSearch {
    AtFloor,
    Deferred { announced: Lsn, epoch: Epoch, checkpoint: Checkpoint },
    /// The floor advanced during the search. Replay starts again from it.
    Moved(Lsn),
}

pub(crate) async fn certified_restore_bootstrap(stream: &Stream, page: &Page) -> Result<Option<(ReplayBase, [u8; 32])>> {
    let Some(journal) = &stream.history else { return Ok(None); };
    if page.floor != Lsn(1) || stream.activation_scope.is_none() { return Ok(None); }
    let [(Lsn(1), commissioned), (Lsn(2), restored), ..] = page.records.as_slice() else { return Ok(None); };
    let entry = stream.decode_unproven(Lsn(2), restored).await?;
    let Record::Checkpoint(checkpoint) = entry.record else { return Ok(None); };
    if !checkpoint.restore || checkpoint.recovery_operation.is_none() { return Ok(None); }
    let first = stream.decode_unproven(Lsn(1), commissioned).await?;
    if first.record != Record::Commissioned || first.epoch != Epoch(1) || first.generation != 1
        || entry.epoch <= first.epoch || entry.generation != first.generation || checkpoint.through != 1
        || checkpoint.manifest.database != stream.database || checkpoint.manifest.epoch != entry.epoch.0
        || checkpoint.key_generation != entry.generation
    {
        return Err(invalid("Invalid commissioned restore bootstrap"));
    }
    let proof = journal.inclusion(stream.id, Lsn(1), Lsn(2)).await.map_err(journal_error)?;
    let refused = |_| invalid("The restore bootstrap disagrees with certified history");
    let mut history = HistorySuffixVerifier::new(proof, journal.anchor()).map_err(refused)?;
    if history.cut().stream() != stream.id || history.cut().end() != Lsn(2) {
        return Err(invalid("The signed restore bootstrap names another cut"));
    }
    let record_sha256 = Sha256::digest(restored).into();
    history.push(Lsn(1), first.epoch, Sha256::digest(commissioned).into()).map_err(refused)?;
    history.push(Lsn(2), entry.epoch, record_sha256).map_err(refused)?;
    history.finish().map_err(refused)?;
    Ok(Some((ReplayBase { announced: Lsn(2), checkpoint }, record_sha256)))
}

pub(crate) async fn sql_checkpoint_base(stream: &Stream, head: Lsn) -> Result<Option<(ReplayBase, Page)>> {
    if head <= Lsn(1) { return Ok(None); }
    let retained = stream.retained_prefix().await.map_err(journal_error)?;
    let at = retained.map_or(Lsn(1), |prefix| prefix.floor);
    let page = match stream.read(at).await {
        Ok(page) => page,
        Err(JournalError::Trimmed { floor }) if retained.is_none() => stream.read(floor).await.map_err(journal_error)?,
        Err(JournalError::Trimmed { .. }) => return Ok(None),
        Err(error) => return Err(journal_error(error)),
    };
    let floor = page.floor;
    if floor == Lsn(0) || floor > head || retained.is_some_and(|prefix| prefix.floor != floor) {
        return Ok(None);
    }
    if floor == Lsn(1) {
        return Ok(certified_restore_bootstrap(stream, &page).await?.map(|(base, _)| (base, page)));
    }
    let base = match retained {
        Some(prefix) => read_bookmarked_base(ReplaySource::live(stream), &page, floor, prefix.checkpoint).await?,
        None => find_base(ReplaySource::live(stream), &page).await?,
    };
    let (announced, checkpoint) = match base {
        BaseSearch::Deferred { announced, checkpoint, .. } => (announced, checkpoint),
        BaseSearch::AtFloor => {
            let Some((at, bytes)) = page.records.first().filter(|(at, _)| *at == floor) else { return Ok(None); };
            let Entry { record: Record::Checkpoint(checkpoint), generation, .. } = stream.decode_unproven(*at, bytes).await? else { return Ok(None); };
            if generation != checkpoint.key_generation { return Err(invalid("Checkpoint generation differs from its announcement")); }
            (*at, checkpoint)
        }
        BaseSearch::Moved(_) => return Ok(None),
    };
    if checkpoint.through.checked_add(1) != Some(floor.0) || announced > head {
        return Ok(None);
    }
    Ok(Some((ReplayBase { announced, checkpoint }, page)))
}

impl BaseSearch {
    fn found(floor: Lsn, announced: Lsn, epoch: Epoch, checkpoint: Checkpoint) -> Self {
        if announced == floor {
            Self::AtFloor
        } else {
            Self::Deferred { announced, epoch, checkpoint }
        }
    }
}

/// The base `B(F)` of a retained floor `F > 1`: the first `Checkpoint` record
/// at or above `F` with `through == F - 1`. It is a function of the committed
/// history alone, so every reader picks the same base even when several
/// checkpoints cover one cut. The floor can move during the search
/// (`BaseSearch::Moved`), and the search restarts from it.
async fn find_base(source: ReplaySource<'_>, first_page: &Page) -> Result<BaseSearch> {
    let floor = first_page.floor;
    let mut at = floor;
    let mut fetched = None;
    loop {
        let page = fetched.as_ref().unwrap_or(first_page);
        if page.floor > floor {
            return Ok(BaseSearch::Moved(page.floor));
        }
        if page.records.first().is_none_or(|(lsn, _)| *lsn != at) {
            if at > page.head {
                return Err(invalid("The retained floor names no checkpoint"));
            }
            return Err(journal_error(JournalError::Unavailable));
        }
        for (lsn, bytes) in &page.records {
            if *lsn != at {
                return Err(journal_error(JournalError::Unavailable));
            }
            if let Entry { epoch, record: Record::Checkpoint(checkpoint), .. } = source.stream.decode(*lsn, bytes).await?
                && checkpoint.through.checked_add(1) == Some(floor.0)
            {
                return Ok(BaseSearch::found(floor, *lsn, epoch, checkpoint));
            }
            at = next(*lsn)?;
        }
        fetched = Some(match source.read(at).await {
            Ok(page) => page,
            Err(JournalError::Trimmed { floor: moved }) if moved > floor => return Ok(BaseSearch::Moved(moved)),
            Err(error) => return Err(journal_error(error)),
        });
    }
}

async fn read_bookmarked_base(
    source: ReplaySource<'_>, first_page: &Page, floor: Lsn, bookmark: Option<Lsn>,
) -> Result<BaseSearch> {
    let bookmark = bookmark.filter(|at| *at >= floor)
        .ok_or_else(|| invalid("The retained floor names no checkpoint"))?;
    let page;
    let bytes = if let Some((_, bytes)) = first_page.records.iter().find(|(at, _)| *at == bookmark) {
        bytes
    } else {
        page = match source.read_checkpoint(bookmark).await {
            Ok(page) if page.floor > floor => return Ok(BaseSearch::Moved(page.floor)),
            Ok(page) => page,
            Err(JournalError::Trimmed { floor: moved }) if moved > floor => return Ok(BaseSearch::Moved(moved)),
            Err(error) => return Err(journal_error(error)),
        };
        let [(at, bytes)] = page.records.as_slice() else {
            return Err(journal_error(JournalError::Unavailable));
        };
        if *at != bookmark || page.head < bookmark {
            return Err(journal_error(JournalError::Unavailable));
        }
        bytes
    };
    let Entry { epoch, generation, record } = source.stream.decode_unproven(bookmark, bytes).await?;
    let Record::Checkpoint(checkpoint) = record else {
        return Err(invalid("The retained bookmark does not name a checkpoint"));
    };
    if checkpoint.through.checked_add(1) != Some(floor.0) || checkpoint.key_generation != generation {
        return Err(invalid("The retained checkpoint does not cover its floor"));
    }
    Ok(BaseSearch::found(floor, bookmark, epoch, checkpoint))
}

async fn find_clean_checkpoint(source: ReplaySource<'_>, head: Lsn) -> Result<Option<Lsn>> {
    let mut at = Lsn(1);
    let mut possible = None;
    let mut clean = None;
    while at <= head {
        let page = match source.read(at).await {
            Ok(page) => page,
            Err(JournalError::Trimmed { floor }) if floor > at => {
                possible = None;
                at = floor;
                continue;
            }
            Err(error) => return Err(journal_error(error)),
        };
        if page.records.first().is_none_or(|(lsn, _)| *lsn != at) {
            return Err(journal_error(JournalError::Unavailable));
        }
        for (lsn, bytes) in page.records.iter().take_while(|(lsn, _)| *lsn <= head) {
            let lsn = *lsn;
            if lsn != at {
                return Err(invalid(
                    "The journal page omitted part of the rotation prefix",
                ));
            }
            at = next(lsn)?;
            match source.stream.decode(lsn, bytes).await {
                Ok(Entry {
                    record: Record::Checkpoint(checkpoint),
                    ..
                }) => possible = Some((lsn, checkpoint.key_generation)),
                Ok(Entry {
                    record:
                        Record::KeyRotate {
                            generation,
                            at: cut,
                        },
                    ..
                }) if possible == Some((Lsn(cut), generation)) => {
                    clean = Some(Lsn(cut));
                    possible = None;
                }
                Err(error) if error.code != "rtdb/erased-under-view" => return Err(error),
                _ => possible = None,
            }
        }
    }
    Ok(clean)
}

fn invalid(message: &str) -> Anomaly {
    Anomaly::fault("rtdb/multi-replay", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(seq: u64) -> ObjectId {
        ObjectId { database: Uuid::nil(), kind: ObjectKind::Manifest, epoch: 1, seq, digest: [0; 32] }
    }

    fn charged(limit: usize) -> SummaryCache<u64> {
        let cache = SummaryCache::<u64>::default();
        cache.charge_to(MemoryBudget::new(limit));
        cache
    }

    #[test]
    fn a_closure_drops_the_summaries_it_no_longer_reaches() {
        let cache = charged(1 << 10);
        for seq in 0..4 {
            cache.insert_as(id(seq), seq, 8);
        }
        let mark = cache.mark();
        // Committed while the closure ran, so the closure could not reach it.
        cache.insert_as(id(9), 9, 8);
        let reached: BTreeMap<_, _> = [2, 3].into_iter().map(|seq| (id(seq), cache.get(id(seq)).unwrap())).collect();
        cache.retain_reached(mark, &reached);
        assert!(cache.get(id(0)).is_none());
        assert!(cache.get(id(1)).is_none());
        assert_eq!(cache.get(id(2)).as_deref(), Some(&2));
        assert_eq!(cache.get(id(3)).as_deref(), Some(&3));
        assert_eq!(cache.get(id(9)).as_deref(), Some(&9));
    }

    #[test]
    fn summaries_are_kept_only_within_the_memory_budget() {
        let budget = MemoryBudget::new(16);
        let cache = SummaryCache::<u64>::default();
        assert_eq!(*cache.insert_as(id(0), 0, 8), 0);
        assert!(cache.get(id(0)).is_none(), "nothing is kept before a budget is set");
        cache.charge_to(Arc::clone(&budget));
        cache.insert_as(id(1), 1, 8);
        cache.insert_as(id(2), 2, 8);
        assert_eq!(*cache.insert_as(id(3), 3, 8), 3);
        assert!(cache.get(id(3)).is_none(), "the budget has no room for a third summary");
        assert_eq!(budget.used_bytes(), 16);
        let mark = cache.mark();
        cache.retain_reached(mark, &BTreeMap::new());
        assert_eq!(budget.used_bytes(), 0);
    }

    mod base {
        use std::sync::Arc;

        use rtdb_crypt::LocalKms;
        use rtdb_stream_journal::{Identity, Journal, reference::MemoryJournal};

        use super::*;

        const DATABASE: Uuid = Uuid::from_u128(0x1234_5678_9abc_def0_1234_5678_9abc_def0);
        const EPOCH: Epoch = Epoch(1);

        struct Fixture {
            stream: Stream,
            handle: Arc<dyn Journal>,
        }

        impl Fixture {
            async fn new() -> Self {
                let handle: Arc<dyn Journal> = Arc::new(MemoryJournal::default().handle(Identity::from_static("urn:rtdb:test:1")));
                let genesis = crate::fixture_genesis(DATABASE);
                let stream = Stream::new(DATABASE, genesis.stream_id(), handle.clone(), Arc::new(LocalKms::new(|| 10)))
                    .with_genesis(genesis).unwrap();
                stream.create().await.unwrap();
                assert_eq!(stream.seal(EPOCH).await, Ok(Lsn(0)));
                Self { stream, handle }
            }

            async fn append(&self, at: u64, record: Record) {
                let entry = Entry { epoch: EPOCH, generation: 1, record };
                let bytes = self.stream.encode(Lsn(at), &entry).await.unwrap();
                assert_eq!(self.stream.append(EPOCH, vec![(Lsn(at), bytes)], || true).await.unwrap().value, Lsn(at));
            }

            async fn trim(&self, through: u64) {
                self.handle.trim(self.stream.id, EPOCH, Lsn(through)).await.unwrap();
            }
        }

        fn checkpoint(seq: u64, through: u64) -> Record {
            Record::Checkpoint(Checkpoint { manifest: id(seq), through, key_generation: 1, restore: false, recovery_operation: None })
        }

        fn filler() -> Record {
            Record::Lease { until: 1 }
        }

        #[tokio::test]
        async fn the_base_is_the_first_checkpoint_when_two_cover_one_cut() {
            let journal = Fixture::new().await;
            for at in 1..=3 {
                journal.append(at, filler()).await;
            }
            // Two checkpoints cover the cut at 2. The first announces a deferred base.
            journal.append(4, checkpoint(1, 2)).await;
            journal.append(5, checkpoint(2, 2)).await;
            journal.trim(2).await;
            let page = journal.stream.read(Lsn(3)).await.unwrap();
            assert_eq!(page.floor, Lsn(3));
            let BaseSearch::Deferred { announced, checkpoint, .. } = find_base(ReplaySource::live(&journal.stream), &page).await.unwrap() else {
                panic!("a checkpoint above the floor is a deferred base");
            };
            assert_eq!((announced, checkpoint.manifest), (Lsn(4), id(1)));
        }

        #[tokio::test]
        async fn a_checkpoint_at_the_floor_is_the_classic_base() {
            let journal = Fixture::new().await;
            for at in 1..=2 {
                journal.append(at, filler()).await;
            }
            journal.append(3, checkpoint(1, 2)).await;
            journal.append(4, checkpoint(2, 2)).await;
            journal.trim(2).await;
            let page = journal.stream.read(Lsn(3)).await.unwrap();
            assert!(matches!(find_base(ReplaySource::live(&journal.stream), &page).await.unwrap(), BaseSearch::AtFloor));
        }

        #[tokio::test]
        async fn a_checkpoint_of_another_cut_is_not_the_base() {
            let journal = Fixture::new().await;
            for at in 1..=3 {
                journal.append(at, filler()).await;
            }
            journal.append(4, checkpoint(1, 1)).await;
            journal.append(5, checkpoint(2, 2)).await;
            journal.trim(2).await;
            let page = journal.stream.read(Lsn(3)).await.unwrap();
            let BaseSearch::Deferred { announced, .. } = find_base(ReplaySource::live(&journal.stream), &page).await.unwrap() else {
                panic!("a checkpoint above the floor is a deferred base");
            };
            assert_eq!(announced, Lsn(5));
        }

        #[tokio::test]
        async fn a_floor_without_a_checkpoint_fails_replay() {
            let journal = Fixture::new().await;
            for at in 1..=5 {
                journal.append(at, filler()).await;
            }
            journal.trim(2).await;
            let page = journal.stream.read(Lsn(3)).await.unwrap();
            let error = find_base(ReplaySource::live(&journal.stream), &page).await.err().unwrap();
            assert_eq!(error.message.as_deref(), Some("The retained floor names no checkpoint"));
        }

        #[tokio::test]
        async fn a_floor_that_moves_during_the_search_restarts_it() {
            let journal = Fixture::new().await;
            // More than one page without a checkpoint at the floor.
            for at in 1..=130 {
                journal.append(at, filler()).await;
            }
            let page = journal.stream.read(Lsn(1)).await.unwrap();
            assert_eq!(page.floor, Lsn(1));
            // A competing writer trims between the pages.
            journal.trim(129).await;
            assert!(matches!(find_base(ReplaySource::live(&journal.stream), &page).await.unwrap(), BaseSearch::Moved(Lsn(130))));
        }
    }
}
