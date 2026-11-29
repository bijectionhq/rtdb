use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

use legacy_journal::{Epoch, JournalError, Lsn, Page, RecoveryEntry, RecoverySource};
use rtdb_format::journal::{Checkpoint, ObjectId, ObjectKind, Record, StoreHoldChange};
use rtdb_index::branches::{BranchCut, BranchEffect, BranchIndex};
use rtdb_store::{ObjectStore, Reachability, VerifiedManifest, read_manifest};
use rtdb_tx::transact::{Receipt, TransactState, TransactionRecord};
use rtdb_types::{Anomaly, MemoryBudget, MemoryReservation, Result, Timestamp, rtdb_v1::Basis};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::journal::{Entry, Stream, journal_error, journal_rewritten, journal_shortened, next};
use crate::multi::store_hold::StoreHolds;

const ROTATING_CHECKPOINT: u8 = 1;
const RESTORED_HISTORY: u8 = 2;
const CHECKPOINT_SOURCE: u8 = 4;
/// The transaction state is CBOR rather than JSON. Readers accept both.
const BINARY_STATE: u8 = 8;
const PORTABLE_BACKUP_SOURCE: u8 = 16;
const PORTABLE_FILE_INDEX: u8 = 32;
const AUTHENTICATED_BACKUP: u8 = 128;
const STORE_PURGE_FLOOR: u8 = 64;

pub struct AppliedEffects {
    pub cut: BranchCut,
    pub previous: BranchCut,
    pub effects: Vec<BranchEffect>,
}

pub struct ChangeHistory<'a> {
    pub index: &'a BranchIndex,
    pub after_floor: u64,
    pub through: u64,
    pub generation: u64,
    pub groups: &'a [AppliedEffects],
    pub now: Timestamp,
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

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BackupAuthentication {
    pub(crate) source: Option<crate::AuthenticatedCut>,
    pub(crate) installation: Option<crate::InstallationAnchor>,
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
    /// The journal ends at `head`, before the `replayed` position this process
    /// already applied: a recovery lost the records between them.
    Shortened { head: Lsn, replayed: Lsn },
    /// The journal no longer holds the history this process replayed through
    /// `at`: the record there changed, or a recovery record follows it.
    Rewritten { at: Lsn },
    /// `resume` is the longest prefix replay had fully applied, which a later
    /// replay continues from instead of starting over.
    Failed { error: Anomaly, resume: Option<Box<Committed>> },
}

impl ReplayError {
    fn failed(error: Anomaly, resume: Option<Committed>) -> Self {
        // A state with no records was never seeded from the journal.
        let resume = resume.filter(|state| !state.records.is_empty()).map(Box::new);
        Self::Failed { error, resume }
    }

    pub(crate) fn into_anomaly(self) -> Anomaly {
        match self {
            Self::Shortened { head, replayed } => journal_shortened(head, replayed),
            Self::Rewritten { at } => journal_rewritten(at),
            Self::Failed { error, .. } => error,
        }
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

/// An operator recovery the retained journal records.
///
/// On a journal that records recoveries itself (Logkeeper at cluster level
/// 10), this is its typed recovery entry, the one record of the recovery:
/// the writer's acknowledgement places RTDB's marker inside it, and an
/// administrator's leaves it without one. On an older journal the marker is
/// an ordinary record the writer's acknowledgement appended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JournalRecovery {
    /// The position of the record.
    pub at: Lsn,
    /// The head the recovery left: the last record it kept.
    pub head: Lsn,
    /// The epoch the record was written under: the recovery fence's.
    pub epoch: Epoch,
    /// The writer's clock when it acknowledged, or the journal's record of
    /// the recovery's time when no writer's marker is inside the entry.
    pub time: Timestamp,
    /// The journal's loss point: records acknowledged after it may be lost.
    /// The head on an older journal.
    pub loss_point: Lsn,
    /// Where the journal's recovered history came from, when it says.
    pub source: Option<RecoverySource>,
    /// The configuration epoch the recovery installed, when the journal
    /// says.
    pub configuration_epoch: Option<u64>,
}

/// The typed recovery entry at `lsn` among a page's entries.
pub(crate) fn typed_recovery(recoveries: &[(Lsn, RecoveryEntry)], lsn: Lsn) -> Option<&RecoveryEntry> {
    recoveries.iter().find(|(at, _)| *at == lsn).map(|(_, entry)| entry)
}

fn store_delivery_expired() -> Anomaly {
    Anomaly::new(rtdb_types::AnomalyCategory::NotFound, "rtdb/cursor-expired",
        "The requested basis precedes the retained store history")
}

pub(crate) struct Committed {
    pub(crate) transactions: TransactState,
    pub(crate) floor: Lsn,
    pub(crate) base: Option<ReplayBase>,
    pub(crate) head: Lsn,
    pub(crate) epoch: Epoch,
    pub(crate) generation: u64,
    pub(crate) lease: Option<(Epoch, i64)>,
    pub(crate) released: Option<Epoch>,
    pub(crate) retired: Option<(Lsn, i64)>,
    pub(crate) records: Vec<Record>,
    pub(crate) effects: Vec<AppliedEffects>,
    pub(crate) rotation: Option<Rotation>,
    pub(crate) coordinates: JournalCoordinates,
    pub(crate) store_purge_floor: u64,
    pub(crate) store_holds: StoreHolds,
    pub(crate) checkpointed_store_history_floor: u64,
    /// The latest retained recovery record.
    pub(crate) recovery: Option<JournalRecovery>,
    /// The epoch of the latest recovery this state includes, from a
    /// recovery record or an installed checkpoint, or 0.
    pub(crate) recovery_epoch: u64,
    /// `recovery_epoch` before the latest recovery record applied.
    prior_recovery_epoch: u64,
    /// The digest of the journal bytes at `head`, when this state read them.
    tail: Option<[u8; 32]>,
}

impl Committed {
    fn empty(stream: &Stream, floor: Lsn) -> Self {
        Self {
            transactions: TransactState::new(*stream.database.as_bytes()),
            floor,
            base: None,
            head: Lsn(floor.0 - 1),
            epoch: Epoch(0),
            generation: 1,
            lease: None,
            released: None,
            retired: None,
            records: Vec::new(),
            effects: Vec::new(),
            rotation: None,
            coordinates: JournalCoordinates::default(),
            store_purge_floor: 0,
            store_holds: StoreHolds::default(),
            checkpointed_store_history_floor: 0,
            recovery: None,
            recovery_epoch: 0,
            prior_recovery_epoch: 0,
            tail: None,
        }
    }

    /// Completes the recovery just applied from the journal's typed entry
    /// with what only the journal knows.
    fn note_typed_recovery(&mut self, typed: &RecoveryEntry) {
        if let Some(recovery) = self.recovery.as_mut().filter(|recovery| recovery.at == typed.at()) {
            recovery.loss_point = typed.loss_point;
            recovery.source = Some(typed.source);
            recovery.configuration_epoch = Some(typed.configuration_epoch);
        }
    }

    /// The recovery epoch a checkpoint through `through` carries: the latest
    /// recovery whose record is at or before `through`.
    pub(crate) fn checkpoint_recovery_epoch(&self, through: Lsn) -> u64 {
        match self.recovery {
            Some(recovery) if recovery.at > through => self.prior_recovery_epoch,
            _ => self.recovery_epoch,
        }
    }

    pub(crate) async fn read_through(
        stream: &Stream,
        store: &dyn ObjectStore,
        end: Lsn,
        previous: Option<Self>,
    ) -> std::result::Result<Self, ReplayError> {
        match Self::read_prefix(stream, store, end, previous).await {
            Err(ReplayError::Failed { error, .. })
                if error.is(rtdb_types::AnomalyKind::MissingObject) || error.code == "rtdb.storage/closed" =>
            {
                // A retired manifest may still exist with its read admission
                // closed. Re-anchor at the current authenticated replay base.
                Self::read_prefix(stream, store, end, None).await
            }
            Err(ReplayError::Failed { error, resume }) if error.code == "rtdb/erased-under-view" => {
                let cut = match find_clean_checkpoint(stream, end).await {
                    Ok(Some(cut)) => cut,
                    Ok(None) => return Err(ReplayError::Failed { error, resume }),
                    Err(error) => return Err(ReplayError::Failed { error, resume }),
                };
                Self::read_prefix(stream, store, end, Some(Self::empty(stream, cut))).await
            }
            result => result,
        }
    }

    async fn read_prefix(
        stream: &Stream,
        store: &dyn ObjectStore,
        end: Lsn,
        mut previous: Option<Self>,
    ) -> std::result::Result<Self, ReplayError> {
        if let Some(state) = previous.as_ref().filter(|state| state.head > end) {
            return Err(ReplayError::Shortened { head: end, replayed: state.head });
        }
        // An operator recovery can replace records this state applied while
        // the head moves past them again, so the first page re-reads the last
        // applied record and checks that it is still there.
        let mut verify = previous.as_ref()
            .filter(|state| !stream.immutable_history() && !state.records.is_empty())
            .map(|state| state.head);
        // A recovery record after a resumed state means the history before it
        // may differ from what the state applied.
        let mut seeded = verify.is_some();
        let mut from = match verify {
            Some(head) => head,
            None => next(previous.as_ref().map_or(Lsn(0), |state| state.head))
                .map_err(|error| ReplayError::failed(error, previous.take()))?,
        };
        loop {
            let mut page = match stream.read_through(from, end).await {
                Ok(page) => page,
                // A trim through the head leaves no record to re-read.
                Err(JournalError::Trimmed { floor }) if verify.is_some_and(|at| next(at).ok() == Some(floor)) => {
                    verify = None;
                    from = floor;
                    continue;
                }
                Err(JournalError::Trimmed { floor }) if from < floor && floor <= end => {
                    previous = None;
                    (verify, seeded) = (None, false);
                    from = floor;
                    continue;
                }
                Err(error) => return Err(ReplayError::failed(journal_error(error), previous)),
            };
            if page.floor == Lsn(0) || page.head < Lsn(page.floor.0 - 1) {
                return Err(ReplayError::failed(invalid("The journal page has invalid bounds"), previous));
            }
            if previous
                .as_ref()
                .is_some_and(|state| state.floor < page.floor)
            {
                previous = None;
                (verify, seeded) = (None, false);
                from = page.floor;
                continue;
            }
            let mut state = previous
                .take()
                .unwrap_or_else(|| Self::empty(stream, page.floor));
            // Retirement can make a later clean checkpoint the replay start before the journal trims to it.
            if state.awaiting_base() && state.floor == page.floor {
                match find_replay_base(stream, &page).await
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
            let recoveries = std::mem::take(&mut page.recoveries);
            let mut records = page.records.into_iter().take_while(|(lsn, _)| *lsn <= end);
            if let Some(at) = verify.take() {
                let Some((lsn, bytes)) = records.next().filter(|(lsn, _)| *lsn == at) else {
                    return Err(ReplayError::failed(journal_error(JournalError::Unavailable), Some(state)));
                };
                match state.replayed(stream, lsn, &bytes, typed_recovery(&recoveries, lsn)).await {
                    Ok(true) => state.tail = Some(Sha256::digest(&bytes).into()),
                    Ok(false) => return Err(ReplayError::Rewritten { at }),
                    Err(error) => return Err(ReplayError::failed(error, Some(state))),
                }
            }
            for (lsn, bytes) in records {
                let typed = typed_recovery(&recoveries, lsn);
                let decoded = match typed {
                    Some(typed) => stream.decode_recovery(lsn, typed, state.generation).await,
                    None => stream.decode(lsn, &bytes).await,
                };
                let entry = match decoded {
                    Ok(entry) => entry,
                    Err(error) => return Err(ReplayError::failed(error, Some(state))),
                };
                if (seeded || stream.immutable_history()) && matches!(entry.record, Record::Recovered { .. }) {
                    return Err(ReplayError::Rewritten { at: state.head });
                }
                // A checkpoint can trim a recovery's record; it still names
                // the recovery, so a state that missed it rebuilds.
                if seeded && matches!(&entry.record, Record::Checkpoint(checkpoint) if checkpoint.recovery_epoch > state.recovery_epoch) {
                    return Err(ReplayError::Rewritten { at: state.head });
                }
                // A failed entry may have applied part of itself, so the state
                // is no longer a prefix of the journal.
                state
                    .apply_entry(stream, store, lsn, entry)
                    .await
                    .map_err(|error| ReplayError::failed(error, None))?;
                if let Some(typed) = typed {
                    state.note_typed_recovery(typed);
                }
                state.tail = Some(Sha256::digest(&bytes).into());
            }
            if state.head == end {
                return Ok(state);
            }
            let following = match next(state.head) {
                Ok(following) if following > from => following,
                Ok(_) => return Err(ReplayError::failed(journal_error(JournalError::Unavailable), Some(state))),
                Err(error) => return Err(ReplayError::failed(error, Some(state))),
            };
            from = following;
            previous = Some(state);
        }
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

    pub(crate) fn retained_changes_after(&self) -> Result<u64> {
        Ok(self.changes_lost_through(Lsn(self.floor.0 - 1))?
            .max(self.coordinates.origin.map_or(0, |origin| origin.through))
            .max(self.store_purge_floor)
            .max(self.transactions.index().store_history_floor()))
    }

    /// Validate a locally materialized Store read against the current ordered
    /// floor while leaving the assigned follower's applied cut untouched.
    pub(crate) async fn require_retained_store_delivery(&self, stream: &Stream, basis: Basis) -> Result<()> {
        let floor = self.store_purge_floor.max(self.transactions.index().store_history_floor());
        if basis.position() < floor {
            return Err(store_delivery_expired());
        }
        let end = stream.head().await?;
        if end < self.head {
            return Err(journal_shortened(end, self.head));
        }
        let verify_seed = !stream.immutable_history() && !self.records.is_empty();
        if end == self.head && !verify_seed {
            return Ok(());
        }
        let from = if verify_seed { self.head } else { next(self.head)? };
        let page = stream.read_through(from, end).await.map_err(journal_error)?;
        let mut expected = from;
        for (lsn, bytes) in page.records.into_iter().take_while(|(lsn, _)| *lsn <= end) {
            if lsn != expected {
                return Err(journal_error(JournalError::Unavailable));
            }
            let recovery = typed_recovery(&page.recoveries, lsn);
            if verify_seed && lsn == self.head {
                if !self.replayed(stream, lsn, &bytes, recovery).await? {
                    return Err(journal_rewritten(self.head));
                }
            } else {
                if recovery.is_some() {
                    return Err(journal_rewritten(self.head));
                }
                // This scan admits no transaction effects. Timed transaction
                // sidecars are verified by replay when it applies the prefix.
                match stream.decode_unproven(lsn, &bytes).await?.record {
                    Record::StorePurgeFloor { keep_from, .. } | Record::StorePurgeReclaim { keep_from, .. }
                        if basis.position() < keep_from => return Err(store_delivery_expired()),
                    Record::Recovered { .. } => return Err(journal_rewritten(self.head)),
                    Record::Checkpoint(cut) if cut.restore || cut.recovery_epoch > self.recovery_epoch =>
                        return Err(journal_rewritten(self.head)),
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
    async fn replayed(&self, stream: &Stream, lsn: Lsn, bytes: &[u8], typed: Option<&RecoveryEntry>) -> Result<bool> {
        if let Some(tail) = self.tail {
            return Ok(<[u8; 32]>::from(Sha256::digest(bytes)) == tail);
        }
        // A state that applied its head without the journal bytes compares
        // the record decoded.
        let entry = match typed {
            Some(typed) => stream.decode_recovery(lsn, typed, self.generation).await?,
            None => stream.decode(lsn, bytes).await?,
        };
        Ok(entry.epoch == self.epoch && entry.generation == self.generation
            && self.records.last() == Some(&entry.record))
    }

    /// A suffix that starts after LSN 1 replays over a checkpoint of the
    /// records before its floor. Until one is installed, no record applies.
    fn awaiting_base(&self) -> bool {
        self.records.is_empty() && self.base.is_none() && self.floor != Lsn(1)
    }

    pub(crate) async fn apply_entry(
        &mut self, stream: &Stream, store: &dyn ObjectStore, lsn: Lsn, entry: Entry,
    ) -> Result<Option<Receipt>> {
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
                // The checkpoint stands for the recovery records it trimmed.
                self.recovery_epoch = self.recovery_epoch.max(checkpoint.recovery_epoch);
                self.prior_recovery_epoch = self.recovery_epoch;
                if first {
                    self.base = Some(ReplayBase { announced: lsn, checkpoint: checkpoint.clone() });
                }
            }
        } else if self.awaiting_base() {
            return Err(invalid("The retained floor does not name a checkpoint"));
        }
        self.apply(lsn, entry)
    }

    pub(crate) fn apply(&mut self, lsn: Lsn, entry: Entry) -> Result<Option<Receipt>> {
        if lsn != next(self.head)? || entry.epoch < self.epoch {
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
        let mut receipt = None;
        let mut effects = None;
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
                let TransactionRecord::Tx(transaction) = &record else {
                    return Err(invalid("A Tx envelope must contain a resolved transaction"));
                };
                effects = Some(transaction.effects().to_vec());
                receipt = self.transactions.apply(self.coordinates.position(lsn)?, record)?;
                self.generation
            }
            Record::Settle { tx_lsn } => {
                let offset = tx_lsn
                    .checked_sub(self.floor.0)
                    .and_then(|offset| usize::try_from(offset).ok());
                let Some(Record::Tx { payload, .. }) =
                    offset.and_then(|offset| self.records.get(offset))
                else {
                    return Err(invalid("Settle has no retained transaction"));
                };
                let TransactionRecord::Tx(transaction) = TransactionRecord::decode(payload)? else {
                    return Err(invalid("Settle does not refer to a resolved transaction"));
                };
                effects = Some(transaction.effects().to_vec());
                receipt = self
                    .transactions
                    .apply(self.coordinates.position(lsn)?, TransactionRecord::Settle {
                        tx_lsn: self.coordinates.position(Lsn(*tx_lsn))?,
                    })?;
                self.generation
            }
            Record::Refuse { tx_lsn } => {
                receipt = self
                    .transactions
                    .apply(self.coordinates.position(lsn)?, TransactionRecord::Refuse {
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
            Record::WriterRelease { lease_until } => {
                if self.lease != Some((entry.epoch, *lease_until))
                    || self.transactions.recover_pending().is_some()
                    || self.transactions.pending_erasure().is_some()
                    || self.rotation.is_some_and(|rotation| !rotation.retirement_armed)
                {
                    return Err(invalid("Writer release does not close a settled current lease"));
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
            Record::Recovered { head, epoch, time } => {
                if *head >= lsn.0 || *epoch != entry.epoch.0 {
                    return Err(invalid("The recovery record does not follow the recovered head under its writer"));
                }
                self.recovery = Some(JournalRecovery {
                    at: lsn,
                    head: Lsn(*head),
                    epoch: entry.epoch,
                    time: Timestamp(*time),
                    loss_point: Lsn(*head),
                    source: None,
                    configuration_epoch: None,
                });
                self.prior_recovery_epoch = self.recovery_epoch;
                self.recovery_epoch = self.recovery_epoch.max(*epoch);
                self.generation
            }
            Record::Pin(_) | Record::Unpin { .. } => self.generation,
            // Replay does not track holds until the trim rule (P7) reads them. Fail
            // closed rather than let a trim pass a hold this replica cannot see.
            Record::Hold(_) | Record::Unhold { .. } => {
                return Err(invalid("Journal holds are not replayed yet"));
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
        self.records.push(entry.record);
        if let (Some(receipt), Some(effects)) = (&receipt, effects)
            && !effects.is_empty()
        {
            self.effects.push(AppliedEffects {
                cut: BranchCut {
                    basis: receipt.basis,
                    system_time: receipt.system_time,
                },
                previous,
                effects,
            });
        }
        Ok(receipt)
    }

    /// A deferred checkpoint describes a cut before the record that announces
    /// it. The records between stay retained and replay after it, so its cut
    /// must lie in this suffix, in the current key generation, with no
    /// restored history installed after it.
    pub(crate) fn announces_deferred(&self, checkpoint: &Checkpoint) -> bool {
        let Some(first) = checkpoint.through.checked_add(1) else { return false };
        !checkpoint.restore
            && checkpoint.through < self.head.0
            && first >= self.floor.0
            && checkpoint.key_generation == self.generation
            && self.records.get((first - self.floor.0) as usize..).is_some_and(|after| {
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

    pub(crate) fn checkpoint_manifests_through(&self, through: Lsn) -> BTreeSet<ObjectId> {
        let count = through.0.saturating_add(1).saturating_sub(self.floor.0) as usize;
        let manifests = self.records.iter().take(count).filter_map(|record| match record {
            Record::Checkpoint(checkpoint) => Some(checkpoint.manifest),
            _ => None,
        });
        self.base.iter().map(|base| base.checkpoint.manifest).chain(manifests).collect()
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
        let image = read_manifest(store, stream.kms.as_ref(), checkpoint.manifest).await?;
        let deferred = next(self.head)? != lsn;
        if checkpoint.manifest.database != stream.database
            || checkpoint.through != self.head.0
            || deferred && (lsn <= self.head || checkpoint.restore)
            || image.generation.number != checkpoint.key_generation
        {
            return Err(invalid(
                "The manifest does not belong to the retained checkpoint",
            ));
        }
        stream.manifests.insert(image.summary());
        let (header, mut bytes) = image
            .contents()
            .payload
            .split_first_chunk::<25>()
            .ok_or_else(|| invalid("The checkpoint image has no basis"))?;
        let position = u64::from_be_bytes(header[..8].try_into().unwrap());
        let system_time = Timestamp(i64::from_be_bytes(header[8..16].try_into().unwrap()));
        let until = i64::from_be_bytes(header[16..24].try_into().unwrap());
        let flags = header[24];
        if flags & (CHECKPOINT_SOURCE | PORTABLE_BACKUP_SOURCE) != 0 && flags & RESTORED_HISTORY == 0
            || flags & (CHECKPOINT_SOURCE | PORTABLE_BACKUP_SOURCE) == (CHECKPOINT_SOURCE | PORTABLE_BACKUP_SOURCE)
            || flags & (PORTABLE_FILE_INDEX | AUTHENTICATED_BACKUP) != 0 && flags & PORTABLE_BACKUP_SOURCE == 0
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
                let (authentication, rest) = if flags & AUTHENTICATED_BACKUP != 0 {
                    let (length, rest) = rest.split_first_chunk::<2>()
                        .ok_or_else(|| invalid("The checkpoint has no authenticated backup length"))?;
                    let (encoded, rest) = rest.split_at_checked(u16::from_be_bytes(*length) as usize)
                        .ok_or_else(|| invalid("The checkpoint has no authenticated backup"))?;
                    let authentication: BackupAuthentication = serde_json::from_slice(encoded)
                        .map_err(|_| invalid("The checkpoint has an invalid authenticated backup"))?;
                    if authentication == BackupAuthentication::default()
                        || authentication.source.is_some_and(|source| !source.matches(basis.incarnation(), through_lsn))
                        || authentication.installation.is_some_and(|anchor| {
                            !anchor.valid() || anchor.position > lsn || checkpoint.restore && anchor.position != lsn
                        })
                    {
                        return Err(invalid("The authenticated backup does not match the restored cut"));
                    }
                    (authentication, rest)
                } else {
                    (BackupAuthentication::default(), rest)
                };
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
                    || index.kind != ObjectKind::File || !image.contents().files.contains(&index)
                {
                    return Err(invalid("The portable file index is outside the checkpoint closure"));
                }
                (Some(index), rest)
            } else {
                (None, rest)
            };
            self.coordinates = JournalCoordinates {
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
        if flags & ROTATING_CHECKPOINT != 0 {
            if checkpoint.restore { return Err(invalid("A restored checkpoint cannot stage a rotation")); }
            if deferred { return Err(invalid("A deferred checkpoint cannot stage a rotation")); }
            self.rotation = Some(Rotation {
                cut: lsn,
                generation: checkpoint.key_generation,
                committed: false,
                retirement: None,
                retirement_armed: false,
            });
        }
        if position > self.coordinates.position(Lsn(checkpoint.through))?
            || self.coordinates.origin.is_some_and(|origin| {
                origin.through > position || (checkpoint.restore && origin.through != position)
            })
        {
            return Err(invalid("The checkpoint image extends past its cut"));
        }
        let expected = BranchCut {
            basis: Basis::new(*stream.database.as_bytes(), position),
            system_time,
        };
        self.transactions = if flags & BINARY_STATE != 0 {
            TransactState::decode_binary_checkpoint(bytes, expected)?
        } else {
            TransactState::decode_checkpoint(bytes, expected)?
        };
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
        Self::checkpoint_payload_in(transactions, until, rotating, coordinates, 0, false)
    }

    /// The checkpoint payload with the transaction state in CBOR when
    /// `binary`, which only readers that know [`BINARY_STATE`] install.
    pub(crate) fn checkpoint_payload_in(
        transactions: &TransactState,
        until: i64,
        rotating: bool,
        coordinates: JournalCoordinates,
        store_purge_floor: u64,
        binary: bool,
    ) -> Result<Vec<u8>> {
        let cut = transactions.index().head();
        let bytes = if binary { transactions.encode_binary_checkpoint()? } else { transactions.encode_checkpoint()? };
        let source = coordinates.origin.and_then(|origin| origin.source);
        let backup = coordinates.origin.and_then(|origin| origin.backup);
        let authentication = backup.map(|backup| backup.authentication).filter(|value| *value != BackupAuthentication::default())
            .map(|value| serde_json::to_vec(&value).map_err(|_| invalid("The backup authentication cannot be encoded")))
            .transpose()?;
        let portable_file_index = coordinates.origin.and_then(|origin| origin.portable_file_index).map(|id| id.to_string());
        let flags = if rotating { ROTATING_CHECKPOINT } else { 0 }
            | if binary { BINARY_STATE } else { 0 }
            | if coordinates.origin.is_some() { RESTORED_HISTORY } else { 0 }
            | if source.is_some() { CHECKPOINT_SOURCE } else { 0 }
            | if backup.is_some() { PORTABLE_BACKUP_SOURCE } else { 0 }
            | if authentication.is_some() { AUTHENTICATED_BACKUP } else { 0 }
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
        payload.extend_from_slice(&bytes);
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
        if floor < self.floor || floor > next(self.head).unwrap_or(self.head) || base.announced < floor
            || (floor == self.floor && self.base.as_ref().is_some_and(|current| current.announced >= base.announced))
            || base.announced > self.head || self.rotation.is_some() || self.retired.is_some()
            || base.checkpoint.restore || base.checkpoint.key_generation != self.generation
            || !matches!(self.records.get((base.announced.0 - self.floor.0) as usize),
                Some(Record::Checkpoint(announced)) if *announced == base.checkpoint)
        {
            return false;
        }
        let Ok(position) = self.coordinates.position(floor) else { return false };
        self.records.drain(..(floor.0 - self.floor.0) as usize);
        self.effects.retain(|group| group.cut.basis.position() >= position);
        self.floor = floor;
        self.base = Some(base);
        self.checkpointed_store_history_floor = store_history_floor;
        if self.recovery.is_some_and(|recovery| recovery.at < floor) {
            self.recovery = None;
        }
        if !self.records.iter().any(|record| matches!(record, Record::Lease { .. })) {
            self.lease = Some((epoch, until));
        }
        if !self.records.iter().any(|record| matches!(record, Record::WriterRelease { .. })) {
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

impl BaseSearch {
    fn found(floor: Lsn, announced: Lsn, epoch: Epoch, checkpoint: Checkpoint) -> Self {
        if announced == floor {
            Self::AtFloor
        } else {
            Self::Deferred { announced, epoch, checkpoint }
        }
    }
}

/// A keeper selection identifies the base even when an earlier checkpoint
/// at the retained floor covers the same cut.
async fn find_replay_base(stream: &Stream, first_page: &Page) -> Result<BaseSearch> {
    let Some(receipt) = stream.selected_checkpoint().await? else {
        return scan_legacy_base(stream, first_page).await;
    };
    let floor = first_page.floor;
    if receipt.logical_floor_lsn > floor {
        return Ok(BaseSearch::Moved(receipt.logical_floor_lsn));
    }
    if receipt.logical_floor_lsn != floor
        || next(receipt.covered_through_lsn)? != floor
        || receipt.checkpoint_lsn < floor
    {
        return Err(invalid("The selected checkpoint has invalid journal bounds"));
    }
    let announced = receipt.checkpoint_lsn;
    let fetched;
    let bytes = if let Some((_, bytes)) = first_page.records.iter().find(|(lsn, _)| *lsn == announced) {
        bytes
    } else {
        fetched = match stream.read_checkpoint_record(announced).await {
            Ok(page) => page,
            Err(JournalError::Trimmed { floor: moved }) if moved > floor => {
                return Ok(BaseSearch::Moved(moved));
            }
            Err(error) => return Err(journal_error(error)),
        };
        if fetched.floor > floor {
            return Ok(BaseSearch::Moved(fetched.floor));
        }
        let [(lsn, bytes)] = fetched.records.as_slice() else {
            return Err(journal_error(JournalError::Unavailable));
        };
        if *lsn != announced || fetched.floor != floor {
            return Err(journal_error(JournalError::Unavailable));
        }
        bytes
    };
    let entry = stream.decode(announced, bytes).await?;
    if let Record::Checkpoint(checkpoint) = entry.record
        && checkpoint.through == receipt.covered_through_lsn.0
        && checkpoint.key_generation == entry.generation
    {
        return Ok(BaseSearch::found(floor, announced, entry.epoch, checkpoint));
    }
    Err(invalid("The selected record does not announce the committed checkpoint"))
}

/// Before the journal retained a checkpoint selection, replay discovered
/// the base in the retained suffix.
async fn scan_legacy_base(stream: &Stream, first_page: &Page) -> Result<BaseSearch> {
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
            // A recovery entry is never a checkpoint.
            if page.recovery(*lsn).is_some() {
                at = next(*lsn)?;
                continue;
            }
            if let Entry { epoch, record: Record::Checkpoint(checkpoint), .. } = stream.decode(*lsn, bytes).await?
                && checkpoint.through.checked_add(1) == Some(floor.0)
            {
                return Ok(BaseSearch::found(floor, *lsn, epoch, checkpoint));
            }
            at = next(*lsn)?;
        }
        fetched = Some(match stream.read(at).await {
            Ok(page) => page,
            Err(JournalError::Trimmed { floor: moved }) if moved > floor => return Ok(BaseSearch::Moved(moved)),
            Err(error) => return Err(journal_error(error)),
        });
    }
}

async fn find_clean_checkpoint(stream: &Stream, head: Lsn) -> Result<Option<Lsn>> {
    let mut at = Lsn(1);
    let mut possible = None;
    let mut clean = None;
    while at <= head {
        let page = match stream.read(at).await {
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
            // A recovery entry neither checkpoints nor rotates keys.
            if page.recovery(lsn).is_some() {
                continue;
            }
            match stream.decode(lsn, bytes).await {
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
}
