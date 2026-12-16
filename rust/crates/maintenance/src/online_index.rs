//! Online, zero-stall resumable index builds with paced backfill, live delta tailing, and atomic cutover.
//!
//! Object roles:
//! - [`OnlineIndexBuilder`]: Passive Object (all work executes on the caller's task; no detached loops or spawns).
//! - [`VersionedIndexTable`]: Passive staged/active index map enforcing strict LSN/version precedence and cut-gated visibility.
//! - [`InMemoryIndexBuildStore`]: Passive checkpoint store persisting canonical [`IndexBuildCheckpoint`] bytes.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use rtdb_budget::qos::{QosLease, ResourceDemand, SharedQosGovernor, TenantQos};
use rtdb_catalog::{
    IndexBuildCheckpoint, IndexBuildPhase, IndexBuildStateMachine, IndexId,
    index_build::INVALID_CHECKPOINT,
};
use rtdb_effects::{Monotonic, system::SystemEffects};
use rtdb_value::{
    coord::{DatabaseId, Version},
    error::{Anomaly, AnomalyCategory, BusyKind, Kind, Result},
    hash::Digest,
    id::TableRef,
};
use sha2::{Digest as _, Sha256};
use tokio_util::sync::CancellationToken;

/// Pacing knobs bounding background backfill I/O, CPU, and checkpoint cadence so foreground traffic never stalls.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BackfillPacing {
    pub max_rows_per_chunk: usize,
    pub max_bytes_per_chunk: usize,
    pub min_inter_chunk_delay: Duration,
    pub checkpoint_every_chunks: u64,
    pub max_delta_events_per_batch: usize,
    pub max_cutover_retries: u32,
}

impl Default for BackfillPacing {
    fn default() -> Self {
        Self {
            max_rows_per_chunk: 512,
            max_bytes_per_chunk: 4 << 20,
            min_inter_chunk_delay: Duration::from_millis(5),
            checkpoint_every_chunks: 1,
            max_delta_events_per_batch: 1_024,
            max_cutover_retries: 64,
        }
    }
}

impl BackfillPacing {
    pub fn validate(&self) -> Result<()> {
        if self.max_rows_per_chunk == 0 {
            return Err(crate::invalid("BackfillPacing.max_rows_per_chunk must be positive"));
        }
        if self.max_bytes_per_chunk == 0 {
            return Err(crate::invalid("BackfillPacing.max_bytes_per_chunk must be positive"));
        }
        if self.checkpoint_every_chunks == 0 {
            return Err(crate::invalid("BackfillPacing.checkpoint_every_chunks must be positive"));
        }
        if self.max_delta_events_per_batch == 0 {
            return Err(crate::invalid("BackfillPacing.max_delta_events_per_batch must be positive"));
        }
        if self.max_cutover_retries == 0 {
            return Err(crate::invalid("BackfillPacing.max_cutover_retries must be positive"));
        }
        Ok(())
    }
}

/// Background QoS class binding an [`OnlineIndexBuilder`] to Wave 1's [`SharedQosGovernor`].
///
/// Defaults to a low-priority background class (`weight = 1`, `min_share = 0.0`, `max_burst = 0.25`) so interactive
/// foreground tenants always retain priority and never stall under DRF contention.
#[derive(Clone, Debug)]
pub struct BackgroundQosBudget {
    pub governor: Arc<SharedQosGovernor>,
    pub background_tenant: DatabaseId,
    pub policy: TenantQos,
    pub chunk_demand: ResourceDemand,
    pub backoff_delay: Duration,
    pub max_backoff_retries: u32,
}

impl BackgroundQosBudget {
    pub fn background(
        governor: Arc<SharedQosGovernor>,
        background_tenant: DatabaseId,
        chunk_demand: ResourceDemand,
    ) -> Self {
        Self {
            governor,
            background_tenant,
            policy: TenantQos { weight: 1, min_share: 0.0, max_burst: 0.25 },
            chunk_demand,
            backoff_delay: Duration::from_millis(10),
            max_backoff_retries: 128,
        }
    }
}

/// Strictly ordered `(version, ordinal)` precedence key used to resolve snapshot backfill rows against live
/// concurrent mutations so a newer `Update`, `Delete`, or `Erase` is never overwritten by an older backfill row.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EntryPrecedence {
    pub version: Version,
    pub ordinal: u64,
}

impl EntryPrecedence {
    pub const fn backfill(version: Version) -> Self {
        Self { version, ordinal: 0 }
    }

    pub const fn delta(version: Version, ordinal: u64) -> Self {
        Self { version, ordinal }
    }
}

/// One row scanned from the immutable base snapshot at `start_cut`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackfillRow {
    pub primary_key: Vec<u8>,
    pub index_key: Vec<u8>,
    pub payload: Vec<u8>,
    pub version: Version,
}

impl BackfillRow {
    pub fn encoded_byte_size(&self) -> usize {
        self.primary_key
            .len()
            .saturating_add(self.index_key.len())
            .saturating_add(self.payload.len())
            .saturating_add(std::mem::size_of::<Version>())
    }
}

/// One bounded chunk returned by [`OnlineIndexSource::scan_snapshot_chunk`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackfillChunk {
    pub rows: Vec<BackfillRow>,
    pub exhausted: bool,
}

/// Mutation kind observed in the live delta stream over `(start_cut, head]`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeltaMutationKind {
    Put { index_key: Vec<u8>, payload: Vec<u8> },
    Update { index_key: Vec<u8>, payload: Vec<u8> },
    Delete,
    Erase,
}

/// One versioned mutation committed concurrently during or after backfill.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeltaEvent {
    pub version: Version,
    pub ordinal: u64,
    pub primary_key: Vec<u8>,
    pub kind: DeltaMutationKind,
}

impl DeltaEvent {
    pub const fn precedence(&self) -> EntryPrecedence {
        EntryPrecedence::delta(self.version, self.ordinal)
    }
}

/// One bounded batch returned by [`OnlineIndexSource::read_delta_batch`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeltaBatch {
    pub events: Vec<DeltaEvent>,
    pub through: Version,
}

/// Result of attempting an atomic index cutover without pausing foreground writers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CutoverAttempt {
    /// Atomic cutover committed: the index is now `Active` for reads at `>= cutover_cut`.
    Committed,
    /// Concurrent foreground writes advanced the live head to `actual_head` during cutover preparation.
    /// Writers were never paused; the builder must re-tail `(cutover_cut, actual_head]` and retry.
    HeadAdvanced(Version),
}

/// Narrow port persisting resumable [`IndexBuildCheckpoint`] records.
#[async_trait]
pub trait IndexBuildStore: Send + Sync {
    async fn load_checkpoint(&self, index_id: &IndexId) -> Result<Option<IndexBuildCheckpoint>>;
    async fn save_checkpoint(&self, checkpoint: &IndexBuildCheckpoint) -> Result<()>;
}

/// Narrow read port supplying snapshot chunks at `start_cut` and live delta mutations over `(tail_cut, head]`.
#[async_trait]
pub trait OnlineIndexSource: Send + Sync {
    async fn current_head(&self) -> Result<Version>;

    /// Return at least one row unless the scan is exhausted.
    async fn scan_snapshot_chunk(
        &self,
        table: &TableRef,
        snapshot_cut: Version,
        after_cursor: Option<&[u8]>,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<BackfillChunk>;

    /// Advance through at least one version even when no events apply to the table.
    async fn read_delta_batch(
        &self,
        table: &TableRef,
        after_cut: Version,
        up_to_cut: Version,
        max_events: usize,
    ) -> Result<DeltaBatch>;
}

/// Narrow write port receiving staged backfill rows, versioned delta mutations, and atomic cutover swaps.
#[async_trait]
pub trait OnlineIndexSink: Send + Sync {
    async fn apply_backfill_chunk(&self, index_id: &IndexId, rows: &[BackfillRow]) -> Result<()>;
    async fn apply_delta_batch(&self, index_id: &IndexId, events: &[DeltaEvent]) -> Result<()>;
    async fn compute_staged_root_digest(&self, index_id: &IndexId) -> Result<Digest>;
    async fn try_atomic_cutover(
        &self,
        index_id: &IndexId,
        table: &TableRef,
        cutover_cut: Version,
        root_digest: Digest,
    ) -> Result<CutoverAttempt>;
    async fn cleanup_staged(&self, index_id: &IndexId) -> Result<()>;
}

/// Summary metrics returned once an online index build reaches [`IndexBuildPhase::Active`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OnlineIndexBuildReport {
    pub index_id: IndexId,
    pub table: TableRef,
    pub start_cut: Version,
    pub active_since_cut: Version,
    pub root_digest: Option<Digest>,
    pub rows_indexed: u64,
    pub bytes_indexed: u64,
    pub chunks_completed: u64,
    pub delta_events_applied: u64,
    pub cutover_retries: u32,
    pub qos_throttle_events: u64,
    pub resumed_from_checkpoint: bool,
}

/// Passive, version-precedence-resolving staged/active index map.
///
/// Guarantees:
/// - Older snapshot backfill rows can never overwrite or resurrect newer `Update`, `Delete`, or `Erase` mutations.
/// - Staged entries are completely invisible to reads until [`Self::activate_at`] flips visibility atomically.
/// - Once active at `active_since_cut`, reads at cuts `< active_since_cut` still observe `None`, while reads at
///   cuts `>= active_since_cut` observe the exact consistent index entries.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VersionedIndexTable {
    by_primary: BTreeMap<Vec<u8>, StagedRowSlot>,
    entries: BTreeMap<(Vec<u8>, Vec<u8>), Vec<u8>>,
    active_since_cut: Option<Version>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct StagedRowSlot {
    precedence: EntryPrecedence,
    live: Option<LiveIndexEntry>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct LiveIndexEntry {
    index_key: Vec<u8>,
    payload: Vec<u8>,
}

/// Outcome of applying one backfill row or delta event into a [`VersionedIndexTable`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApplyOutcome {
    Applied,
    IgnoredStale,
}

impl VersionedIndexTable {
    pub fn new() -> Self {
        Self::default()
    }

    /// Applies a base-snapshot backfill row with precedence `(row.version, 0)`.
    /// Ignored if a newer version for `row.primary_key` has already been applied (including a `Delete` or `Erase`).
    pub fn apply_backfill_row(&mut self, row: &BackfillRow) -> ApplyOutcome {
        let incoming = EntryPrecedence::backfill(row.version);
        self.apply_live(&row.primary_key, incoming, &row.index_key, &row.payload)
    }

    /// Applies a live delta event with strict `(event.version, event.ordinal)` precedence.
    pub fn apply_delta_event(&mut self, event: &DeltaEvent) -> ApplyOutcome {
        let incoming = event.precedence();
        match &event.kind {
            DeltaMutationKind::Put { index_key, payload } | DeltaMutationKind::Update { index_key, payload } => {
                self.apply_live(&event.primary_key, incoming, index_key, payload)
            }
            DeltaMutationKind::Delete | DeltaMutationKind::Erase => {
                self.apply_removal(&event.primary_key, incoming)
            }
        }
    }

    fn apply_live(
        &mut self,
        primary_key: &[u8],
        incoming: EntryPrecedence,
        index_key: &[u8],
        payload: &[u8],
    ) -> ApplyOutcome {
        if let Some(existing) = self.by_primary.get(primary_key) {
            if existing.precedence >= incoming {
                return ApplyOutcome::IgnoredStale;
            }
            if let Some(old_live) = &existing.live {
                self.entries.remove(&(old_live.index_key.clone(), primary_key.to_vec()));
            }
        }
        self.entries.insert((index_key.to_vec(), primary_key.to_vec()), payload.to_vec());
        self.by_primary.insert(
            primary_key.to_vec(),
            StagedRowSlot {
                precedence: incoming,
                live: Some(LiveIndexEntry {
                    index_key: index_key.to_vec(),
                    payload: payload.to_vec(),
                }),
            },
        );
        ApplyOutcome::Applied
    }

    fn apply_removal(&mut self, primary_key: &[u8], incoming: EntryPrecedence) -> ApplyOutcome {
        if let Some(existing) = self.by_primary.get(primary_key) {
            if existing.precedence >= incoming {
                return ApplyOutcome::IgnoredStale;
            }
            if let Some(old_live) = &existing.live {
                self.entries.remove(&(old_live.index_key.clone(), primary_key.to_vec()));
            }
        }
        // Retain versioned tombstone (with zero key/payload bytes) during build so an out-of-order stale
        // backfill row can never resurrect a deleted or erased entity.
        self.by_primary.insert(
            primary_key.to_vec(),
            StagedRowSlot { precedence: incoming, live: None },
        );
        ApplyOutcome::Applied
    }

    /// Computes a deterministic canonical SHA-256 root digest over all live `(index_key, primary_key) -> payload`
    /// entries, independent of insertion order or staging tombstones.
    pub fn root_digest(&self) -> Digest {
        let mut hasher = Sha256::new();
        hasher.update(b"rtdb.online-index.root.v1\0");
        hasher.update((self.entries.len() as u64).to_be_bytes());
        for ((index_key, primary_key), payload) in &self.entries {
            hasher.update((index_key.len() as u64).to_be_bytes());
            hasher.update(index_key);
            hasher.update((primary_key.len() as u64).to_be_bytes());
            hasher.update(primary_key);
            hasher.update((payload.len() as u64).to_be_bytes());
            hasher.update(payload);
        }
        hasher.finalize().into()
    }

    /// Atomically flips visibility on at `cutover_cut` and compacts staging tombstones.
    pub fn activate_at(&mut self, cutover_cut: Version) {
        self.active_since_cut = Some(cutover_cut);
        self.by_primary.retain(|_, slot| slot.live.is_some());
    }

    pub fn active_since_cut(&self) -> Option<Version> {
        self.active_since_cut
    }

    pub fn is_visible_at(&self, cut: Version) -> bool {
        self.active_since_cut.is_some_and(|since| cut >= since)
    }

    /// Looks up all `(primary_key, payload)` rows matching `index_key` if and only if the index is active at `cut`.
    pub fn lookup_at(&self, cut: Version, index_key: &[u8]) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
        if !self.is_visible_at(cut) {
            return None;
        }
        let start = (index_key.to_vec(), Vec::new());
        let matches = self
            .entries
            .range(start..)
            .take_while(|((k, _), _)| k.as_slice() == index_key)
            .map(|((_, pk), payload)| (pk.clone(), payload.clone()))
            .collect();
        Some(matches)
    }

    /// Returns a canonical copy of all active entries if and only if the index is visible at `cut`.
    pub fn visible_entries_at(&self, cut: Version) -> Option<BTreeMap<(Vec<u8>, Vec<u8>), Vec<u8>>> {
        if !self.is_visible_at(cut) {
            return None;
        }
        Some(self.entries.clone())
    }

    /// Returns the number of live indexed entries (staged or active).
    pub fn live_len(&self) -> usize {
        self.entries.len()
    }

    /// Returns the raw canonical live entry map (primarily for build verification and digest audits).
    pub fn canonical_entries(&self) -> &BTreeMap<(Vec<u8>, Vec<u8>), Vec<u8>> {
        &self.entries
    }
}

/// Passive in-memory [`IndexBuildStore`] persisting canonical binary checkpoint encodings.
#[derive(Clone, Debug, Default)]
pub struct InMemoryIndexBuildStore {
    inner: Arc<Mutex<BTreeMap<IndexId, Vec<u8>>>>,
    saves: Arc<Mutex<Vec<IndexBuildCheckpoint>>>,
}

impl InMemoryIndexBuildStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn saved_history(&self) -> Vec<IndexBuildCheckpoint> {
        self.saves.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    pub fn raw_bytes(&self, index_id: &IndexId) -> Option<Vec<u8>> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner()).get(index_id).cloned()
    }
}

#[async_trait]
impl IndexBuildStore for InMemoryIndexBuildStore {
    async fn load_checkpoint(&self, index_id: &IndexId) -> Result<Option<IndexBuildCheckpoint>> {
        let raw = self.inner.lock().unwrap_or_else(|p| p.into_inner()).get(index_id).cloned();
        match raw {
            None => Ok(None),
            Some(bytes) => Ok(Some(IndexBuildCheckpoint::decode_bytes(&bytes)?)),
        }
    }

    async fn save_checkpoint(&self, checkpoint: &IndexBuildCheckpoint) -> Result<()> {
        checkpoint.validate()?;
        let encoded = checkpoint.encode_bytes();
        self.inner
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(checkpoint.phase.index_id().clone(), encoded);
        self.saves.lock().unwrap_or_else(|p| p.into_inner()).push(checkpoint.clone());
        Ok(())
    }
}

/// Passive background online index builder coordinating paced snapshot backfill, resumable checkpointing,
/// live delta catch-up, and zero-pause atomic cutover.
pub struct OnlineIndexBuilder {
    pacing: BackfillPacing,
    qos: Option<BackgroundQosBudget>,
    clock: Arc<dyn Monotonic>,
}

impl OnlineIndexBuilder {
    pub fn new(pacing: BackfillPacing) -> Result<Self> {
        pacing.validate()?;
        Ok(Self {
            pacing,
            qos: None,
            clock: Arc::new(SystemEffects::new()),
        })
    }

    pub fn with_clock(mut self, clock: Arc<dyn Monotonic>) -> Self {
        self.clock = clock;
        self
    }

    pub fn with_qos(mut self, qos: BackgroundQosBudget) -> Self {
        self.qos = Some(qos);
        self
    }

    /// Runs a new online index build or resumes an interrupted build from its persisted [`IndexBuildCheckpoint`].
    ///
    /// - Transient errors (`Busy`, `Unavailable`, `Interrupted`) and cancellation leave the latest persisted
    ///   checkpoint intact so a restarted worker resumes from the exact persisted cursor.
    /// - Fatal errors (`Incorrect`, `Fault`, `NotFound`, `Unsupported`, `Forbidden`) abort the build, persist the
    ///   `Aborted` checkpoint, and clean up staged artefacts via [`OnlineIndexSink::cleanup_staged`].
    pub async fn build_or_resume<S, K, P>(
        &self,
        index_id: IndexId,
        table: TableRef,
        source: &S,
        sink: &K,
        store: &P,
        cancel: &CancellationToken,
    ) -> Result<OnlineIndexBuildReport>
    where
        S: OnlineIndexSource,
        K: OnlineIndexSink,
        P: IndexBuildStore,
    {
        if let Some(qos) = &self.qos {
            qos.governor.register(qos.background_tenant, qos.policy);
        }

        let (mut sm, resumed_from_checkpoint) = match store.load_checkpoint(&index_id).await? {
            Some(cp) => {
                let sm = IndexBuildStateMachine::from_checkpoint(cp)?;
                if sm.table() != &table {
                    return Err(Anomaly::from_code(
                        INVALID_CHECKPOINT,
                        format!(
                            "Persisted checkpoint for index {} targets table {}, not {}",
                            index_id,
                            sm.table(),
                            table
                        ),
                    ));
                }
                (sm, true)
            }
            None => {
                let start_cut = source.current_head().await?;
                let sm = IndexBuildStateMachine::plan(index_id.clone(), table.clone(), start_cut)?;
                store.save_checkpoint(&sm.checkpoint()).await?;
                (sm, false)
            }
        };

        // Fast-path terminal phases.
        match sm.phase() {
            IndexBuildPhase::Active { active_since_cut, .. } => {
                return Ok(OnlineIndexBuildReport {
                    index_id,
                    table,
                    start_cut: sm.start_cut(),
                    active_since_cut: *active_since_cut,
                    root_digest: None,
                    rows_indexed: sm.rows_indexed(),
                    bytes_indexed: sm.bytes_indexed(),
                    chunks_completed: sm.chunks_completed(),
                    delta_events_applied: sm.delta_events_applied(),
                    cutover_retries: 0,
                    qos_throttle_events: 0,
                    resumed_from_checkpoint,
                });
            }
            IndexBuildPhase::Aborted { reason, .. } => {
                return Err(Anomaly::from_code(
                    crate::errors::ONLINE_INDEX_ABORTED,
                    format!("Index build {} was previously aborted: {reason}", index_id),
                ));
            }
            _ => {}
        }

        let mut qos_throttle_events = 0u64;
        let mut cutover_retries = 0u32;
        let mut chunks_since_checkpoint = 0u64;

        // Phase 1: Paced, resumable chunked snapshot backfill at `start_cut`.
        while matches!(sm.phase(), IndexBuildPhase::Planned { .. } | IndexBuildPhase::Backfilling { .. }) {
            check_cancelled(cancel)?;
            let lease = self.acquire_qos_lease(cancel, &mut qos_throttle_events).await?;

            let start_cut = sm.start_cut();
            let cursor = sm.phase().cursor().map(ToOwned::to_owned);
            let chunk = match source
                .scan_snapshot_chunk(
                    &table,
                    start_cut,
                    cursor.as_deref(),
                    self.pacing.max_rows_per_chunk,
                    self.pacing.max_bytes_per_chunk,
                )
                .await
            {
                Ok(chunk) => chunk,
                Err(err) => {
                    drop(lease);
                    return Err(self.handle_build_error(&mut sm, sink, store, err).await);
                }
            };

            if let Err(err) = validate_backfill_chunk(start_cut, cursor.as_deref(), &chunk) {
                drop(lease);
                return Err(self.handle_build_error(&mut sm, sink, store, err).await);
            }

            if !chunk.rows.is_empty() {
                if let Err(err) = sink.apply_backfill_chunk(&index_id, &chunk.rows).await {
                    drop(lease);
                    return Err(self.handle_build_error(&mut sm, sink, store, err).await);
                }
                let chunk_bytes: u64 = chunk
                    .rows
                    .iter()
                    .map(|row| row.encoded_byte_size() as u64)
                    .fold(0u64, u64::saturating_add);
                let next_cursor = chunk.rows.last().map(|row| row.primary_key.clone());
                sm.advance_chunk(next_cursor, chunk.rows.len() as u64, chunk_bytes)?;
                chunks_since_checkpoint = chunks_since_checkpoint.saturating_add(1);
                if chunks_since_checkpoint >= self.pacing.checkpoint_every_chunks || chunk.exhausted {
                    store.save_checkpoint(&sm.checkpoint()).await?;
                    chunks_since_checkpoint = 0;
                }
            }

            drop(lease);

            if chunk.exhausted {
                sm.begin_catchup()?;
                store.save_checkpoint(&sm.checkpoint()).await?;
                break;
            }

            self.pace_between_chunks().await;
        }

        // Phase 2 & 3: Live delta tailing over `(start_cut, head]` and zero-pause atomic cutover.
        loop {
            check_cancelled(cancel)?;
            match sm.phase().clone() {
                IndexBuildPhase::CatchingUp { tail_cut, .. } => {
                    let target_head = match source.current_head().await {
                        Ok(head) => head,
                        Err(err) => return Err(self.handle_build_error(&mut sm, sink, store, err).await),
                    };

                    if tail_cut == target_head {
                        let digest = match sink.compute_staged_root_digest(&index_id).await {
                            Ok(d) => d,
                            Err(err) => return Err(self.handle_build_error(&mut sm, sink, store, err).await),
                        };
                        sm.mark_ready_for_cutover(target_head, digest)?;
                        store.save_checkpoint(&sm.checkpoint()).await?;
                        continue;
                    }

                    let lease = self.acquire_qos_lease(cancel, &mut qos_throttle_events).await?;
                    let batch = match source
                        .read_delta_batch(&table, tail_cut, target_head, self.pacing.max_delta_events_per_batch)
                        .await
                    {
                        Ok(batch) => batch,
                        Err(err) => {
                            drop(lease);
                            return Err(self.handle_build_error(&mut sm, sink, store, err).await);
                        }
                    };

                    if let Err(err) = validate_delta_batch(tail_cut, target_head, &batch) {
                        drop(lease);
                        return Err(self.handle_build_error(&mut sm, sink, store, err).await);
                    }

                    if !batch.events.is_empty()
                        && let Err(err) = sink.apply_delta_batch(&index_id, &batch.events).await
                    {
                        drop(lease);
                        return Err(self.handle_build_error(&mut sm, sink, store, err).await);
                    }

                    sm.apply_tail_delta(batch.through, batch.events.len() as u64)?;
                    store.save_checkpoint(&sm.checkpoint()).await?;
                    drop(lease);

                    if batch.through < target_head {
                        self.pace_between_chunks().await;
                    }
                }
                IndexBuildPhase::ReadyForCutover { cutover_cut, index_root_digest, .. } => {
                    let observed_head = match source.current_head().await {
                        Ok(head) => head,
                        Err(err) => return Err(self.handle_build_error(&mut sm, sink, store, err).await),
                    };

                    if observed_head > cutover_cut {
                        cutover_retries = cutover_retries.saturating_add(1);
                        if cutover_retries > self.pacing.max_cutover_retries {
                            return Err(Anomaly::from_code(
                                crate::errors::ONLINE_INDEX_CUTOVER_CONTENTION,
                                format!(
                                    "Online index {} exceeded {} cutover retries while head advanced to {observed_head}",
                                    index_id, self.pacing.max_cutover_retries
                                ),
                            ));
                        }
                        sm.resume_catchup()?;
                        store.save_checkpoint(&sm.checkpoint()).await?;
                        continue;
                    }

                    match sink.try_atomic_cutover(&index_id, &table, cutover_cut, index_root_digest).await {
                        Ok(CutoverAttempt::Committed) => {
                            sm.commit_atomic_cutover(cutover_cut)?;
                            store.save_checkpoint(&sm.checkpoint()).await?;
                            return Ok(OnlineIndexBuildReport {
                                index_id,
                                table,
                                start_cut: sm.start_cut(),
                                active_since_cut: cutover_cut,
                                root_digest: Some(index_root_digest),
                                rows_indexed: sm.rows_indexed(),
                                bytes_indexed: sm.bytes_indexed(),
                                chunks_completed: sm.chunks_completed(),
                                delta_events_applied: sm.delta_events_applied(),
                                cutover_retries,
                                qos_throttle_events,
                                resumed_from_checkpoint,
                            });
                        }
                        Ok(CutoverAttempt::HeadAdvanced(new_head)) => {
                            if new_head <= cutover_cut {
                                let err = Anomaly::from_code(
                                    crate::errors::ONLINE_INDEX_OUT_OF_ORDER,
                                    format!(
                                        "Cutover reported HeadAdvanced({new_head}) which is not greater than cutover_cut {cutover_cut}"
                                    ),
                                );
                                return Err(self.handle_build_error(&mut sm, sink, store, err).await);
                            }
                            cutover_retries = cutover_retries.saturating_add(1);
                            if cutover_retries > self.pacing.max_cutover_retries {
                                return Err(Anomaly::from_code(
                                    crate::errors::ONLINE_INDEX_CUTOVER_CONTENTION,
                                    format!(
                                        "Online index {} exceeded {} cutover retries while head advanced to {new_head}",
                                        index_id, self.pacing.max_cutover_retries
                                    ),
                                ));
                            }
                            sm.resume_catchup()?;
                            store.save_checkpoint(&sm.checkpoint()).await?;
                        }
                        Err(err) => {
                            return Err(self.handle_build_error(&mut sm, sink, store, err).await);
                        }
                    }
                }
                other => {
                    return Err(crate::invalid(format!(
                        "Unexpected online index build phase {} during catch-up/cutover",
                        other.phase_name()
                    )));
                }
            }
        }
    }

    /// Explicitly aborts a non-terminal online index build, persists the `Aborted` checkpoint, and cleans up
    /// any staged index artefacts.
    pub async fn abort_build<K, P>(
        &self,
        index_id: &IndexId,
        reason: impl Into<String>,
        sink: &K,
        store: &P,
    ) -> Result<IndexBuildCheckpoint>
    where
        K: OnlineIndexSink,
        P: IndexBuildStore,
    {
        let Some(cp) = store.load_checkpoint(index_id).await? else {
            return Err(Anomaly::from_code(
                crate::errors::ONLINE_INDEX_NOT_FOUND,
                format!("No online index build checkpoint exists for {}", index_id),
            ));
        };
        let mut sm = IndexBuildStateMachine::from_checkpoint(cp)?;
        sm.abort(reason)?;
        let aborted = sm.checkpoint();
        store.save_checkpoint(&aborted).await?;
        sink.cleanup_staged(index_id).await?;
        Ok(aborted)
    }

    async fn acquire_qos_lease(
        &self,
        cancel: &CancellationToken,
        throttle_events: &mut u64,
    ) -> Result<Option<QosLease>> {
        let Some(qos) = &self.qos else {
            return Ok(None);
        };
        let mut attempt = 0u32;
        loop {
            check_cancelled(cancel)?;
            match qos.governor.admit_lease(qos.background_tenant, qos.chunk_demand) {
                Ok(lease) => return Ok(Some(lease)),
                Err(err) if matches!(err.code.kind, Kind::Busy(BusyKind::Overloaded(_))) => {
                    *throttle_events = throttle_events.saturating_add(1);
                    attempt = attempt.saturating_add(1);
                    if attempt > qos.max_backoff_retries {
                        return Err(err);
                    }
                    if qos.backoff_delay.is_zero() {
                        self.clock.yield_now().await;
                    } else {
                        self.clock.sleep(qos.backoff_delay).await;
                    }
                }
                Err(err) => return Err(err),
            }
        }
    }

    async fn pace_between_chunks(&self) {
        if self.pacing.min_inter_chunk_delay.is_zero() {
            self.clock.yield_now().await;
        } else {
            self.clock.sleep(self.pacing.min_inter_chunk_delay).await;
        }
    }

    async fn handle_build_error<K, P>(
        &self,
        sm: &mut IndexBuildStateMachine,
        sink: &K,
        store: &P,
        err: Anomaly,
    ) -> Anomaly
    where
        K: OnlineIndexSink,
        P: IndexBuildStore,
    {
        let transient = matches!(
            err.category(),
            AnomalyCategory::Busy | AnomalyCategory::Unavailable | AnomalyCategory::Interrupted
        );
        if !transient && !sm.phase().is_terminal() {
            let reason = match err.message.as_deref() {
                Some(message) if !message.is_empty() => format!("{}: {message}", err.code.name),
                _ => err.code.name.to_owned(),
            };
            if sm.abort(reason).is_ok() {
                let _ = store.save_checkpoint(&sm.checkpoint()).await;
                let _ = sink.cleanup_staged(sm.index_id()).await;
            }
        }
        err
    }
}

fn check_cancelled(cancel: &CancellationToken) -> Result<()> {
    if cancel.is_cancelled() {
        return Err(Anomaly::from_code(
            crate::errors::CAPTURED,
            "Online index build cancelled; checkpoint preserved for resume",
        ));
    }
    Ok(())
}

fn validate_backfill_chunk(
    start_cut: Version,
    prev_cursor: Option<&[u8]>,
    chunk: &BackfillChunk,
) -> Result<()> {
    if chunk.rows.is_empty() && !chunk.exhausted {
        return Err(Anomaly::from_code(
            crate::errors::ONLINE_INDEX_OUT_OF_ORDER,
            "An empty snapshot chunk must finish the scan",
        ));
    }
    let mut prev: Option<&[u8]> = prev_cursor;
    for row in &chunk.rows {
        if row.version > start_cut {
            return Err(Anomaly::from_code(
                crate::errors::ONLINE_INDEX_OUT_OF_ORDER,
                format!(
                    "Snapshot backfill row version {} exceeds snapshot start_cut {}",
                    row.version, start_cut
                ),
            ));
        }
        if let Some(last) = prev
            && row.primary_key.as_slice() <= last
        {
            return Err(Anomaly::from_code(
                crate::errors::ONLINE_INDEX_OUT_OF_ORDER,
                "Snapshot backfill chunk rows must be strictly ordered after the resume cursor",
            ));
        }
        prev = Some(&row.primary_key);
    }
    Ok(())
}

fn validate_delta_batch(after_cut: Version, up_to_cut: Version, batch: &DeltaBatch) -> Result<()> {
    if batch.through <= after_cut || batch.through > up_to_cut {
        return Err(Anomaly::from_code(
            crate::errors::ONLINE_INDEX_OUT_OF_ORDER,
            format!(
                "Delta batch through {} is outside ({after_cut}, {up_to_cut}]",
                batch.through
            ),
        ));
    }
    let mut prev_prec: Option<EntryPrecedence> = None;
    for event in &batch.events {
        if event.version <= after_cut || event.version > batch.through {
            return Err(Anomaly::from_code(
                crate::errors::ONLINE_INDEX_OUT_OF_ORDER,
                format!(
                    "Delta event version {} is outside ({after_cut}, {}]",
                    event.version, batch.through
                ),
            ));
        }
        let prec = event.precedence();
        if let Some(last) = prev_prec
            && prec < last
        {
            return Err(Anomaly::from_code(
                crate::errors::ONLINE_INDEX_OUT_OF_ORDER,
                "Delta batch events must be ordered monotonically by (version, ordinal)",
            ));
        }
        prev_prec = Some(prec);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use rtdb_budget::qos::ResourceCapacities;
    use rtdb_effects::{Pause, Tick};
    use rtdb_value::error::{Code, FaultKind, UnavailableKind};

    use super::*;

    #[test]
    fn empty_snapshot_chunk_must_finish_the_scan() {
        let mut chunk = BackfillChunk { rows: vec![], exhausted: false };
        assert_eq!(
            validate_backfill_chunk(Version(5), None, &chunk).unwrap_err().code,
            crate::errors::ONLINE_INDEX_OUT_OF_ORDER
        );
        chunk.exhausted = true;
        validate_backfill_chunk(Version(5), None, &chunk).unwrap();
    }

    #[test]
    fn empty_delta_batch_must_advance_the_tail() {
        let mut batch = DeltaBatch { events: vec![], through: Version(5) };
        assert_eq!(
            validate_delta_batch(Version(5), Version(8), &batch).unwrap_err().code,
            crate::errors::ONLINE_INDEX_OUT_OF_ORDER
        );
        batch.through = Version(8);
        validate_delta_batch(Version(5), Version(8), &batch).unwrap();
    }

    /// Zero-wall-time deterministic monotonic clock counting pacing sleeps for fast, flake-free tests.
    struct CountingInstantClock {
        sleeps: AtomicUsize,
        yields: AtomicUsize,
    }

    impl CountingInstantClock {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                sleeps: AtomicUsize::new(0),
                yields: AtomicUsize::new(0),
            })
        }

        fn sleeps(&self) -> usize {
            self.sleeps.load(Ordering::Relaxed)
        }
    }

    impl Monotonic for CountingInstantClock {
        fn now(&self) -> Tick {
            Tick::from_tokio(tokio::time::Instant::now())
        }

        fn sleep_until(&self, _deadline: Tick) -> Pause<'_> {
            self.sleeps.fetch_add(1, Ordering::Relaxed);
            Box::pin(tokio::task::yield_now())
        }

        fn yield_now(&self) -> Pause<'_> {
            self.yields.fetch_add(1, Ordering::Relaxed);
            Box::pin(tokio::task::yield_now())
        }

        fn cooperate(&self) -> Pause<'_> {
            Box::pin(tokio::task::consume_budget())
        }
    }

    /// Simulated versioned MVCC table + staged/active online index engine supporting concurrent mutations,
    /// snapshot reads at `start_cut`, live delta tailing, crash injection, and atomic cutover.
    struct SimulatedTableAndIndexes {
        inner: Mutex<SimState>,
    }

    struct SimState {
        head: Version,
        /// Full versioned history per primary key so snapshot scans at any `start_cut` are exact!
        history: BTreeMap<Vec<u8>, Vec<RowHistoryEntry>>,
        /// Ordered delta log of every mutation committed.
        deltas: Vec<DeltaEvent>,
        /// Staged or active online indexes by `IndexId`.
        indexes: BTreeMap<IndexId, VersionedIndexTable>,
        /// Optional hook invoked after each snapshot scan chunk (to simulate concurrent foreground writes).
        on_scan_chunk: Option<Box<dyn FnMut(&mut SimState, usize) + Send>>,
        scan_chunks_served: usize,
        /// Optional hook invoked on first cutover attempt (to simulate concurrent write arriving during cutover prep).
        on_cutover_attempt: Option<Box<dyn FnMut(&mut SimState, usize) + Send>>,
        cutover_attempts: usize,
        /// Optional crash/error injection on a specific chunk ordinal (1-indexed).
        fail_on_scan_chunk: Option<(usize, Anomaly)>,
        /// Track how many staged cleanups were executed.
        cleanups: usize,
        /// Track every cursor requested by snapshot scans to prove exact cursor resume without re-scanning.
        observed_scan_cursors: Vec<Option<Vec<u8>>>,
    }

    #[derive(Clone)]
    struct RowHistoryEntry {
        version: Version,
        live: Option<(Vec<u8>, Vec<u8>)>,
    }

    impl SimulatedTableAndIndexes {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                inner: Mutex::new(SimState {
                    head: Version(0),
                    history: BTreeMap::new(),
                    deltas: Vec::new(),
                    indexes: BTreeMap::new(),
                    on_scan_chunk: None,
                    scan_chunks_served: 0,
                    on_cutover_attempt: None,
                    cutover_attempts: 0,
                    fail_on_scan_chunk: None,
                    cleanups: 0,
                    observed_scan_cursors: Vec::new(),
                }),
            })
        }

        fn commit_batch(&self, mutations: Vec<(Vec<u8>, DeltaMutationKind)>) -> Version {
            let mut state = self.inner.lock().unwrap();
            Self::commit_batch_locked(&mut state, mutations)
        }

        fn commit_batch_locked(
            state: &mut SimState,
            mutations: Vec<(Vec<u8>, DeltaMutationKind)>,
        ) -> Version {
            state.head = Version(state.head.0 + 1);
            let version = state.head;
            for (idx, (pk, kind)) in mutations.into_iter().enumerate() {
                let ordinal = (idx as u64) + 1;
                let live = match &kind {
                    DeltaMutationKind::Put { index_key, payload }
                    | DeltaMutationKind::Update { index_key, payload } => {
                        Some((index_key.clone(), payload.clone()))
                    }
                    DeltaMutationKind::Delete | DeltaMutationKind::Erase => None,
                };
                state
                    .history
                    .entry(pk.clone())
                    .or_default()
                    .push(RowHistoryEntry { version, live });
                state.deltas.push(DeltaEvent {
                    version,
                    ordinal,
                    primary_key: pk,
                    kind,
                });
            }
            version
        }

        /// Builds a fresh, ground-truth full-table index directly at `at_cut` for bit-for-bit equivalence checks.
        fn fresh_full_table_build(&self, at_cut: Version) -> VersionedIndexTable {
            let state = self.inner.lock().unwrap();
            let mut fresh = VersionedIndexTable::new();
            for (pk, versions) in &state.history {
                if let Some(latest) = versions.iter().rfind(|v| v.version <= at_cut)
                    && let Some((index_key, payload)) = &latest.live
                {
                    fresh.apply_backfill_row(&BackfillRow {
                        primary_key: pk.clone(),
                        index_key: index_key.clone(),
                        payload: payload.clone(),
                        version: latest.version,
                    });
                }
            }
            fresh.activate_at(at_cut);
            fresh
        }

        fn set_on_scan_chunk<F>(&self, f: F)
        where
            F: FnMut(&mut SimState, usize) + Send + 'static,
        {
            self.inner.lock().unwrap().on_scan_chunk = Some(Box::new(f));
        }

        fn set_on_cutover_attempt<F>(&self, f: F)
        where
            F: FnMut(&mut SimState, usize) + Send + 'static,
        {
            self.inner.lock().unwrap().on_cutover_attempt = Some(Box::new(f));
        }

        fn set_fail_on_scan_chunk(&self, chunk_ordinal: usize, err: Anomaly) {
            self.inner.lock().unwrap().fail_on_scan_chunk = Some((chunk_ordinal, err));
        }

        fn clear_fail_on_scan_chunk(&self) {
            self.inner.lock().unwrap().fail_on_scan_chunk = None;
        }

        fn index_clone(&self, index_id: &IndexId) -> Option<VersionedIndexTable> {
            self.inner.lock().unwrap().indexes.get(index_id).cloned()
        }

        fn observed_scan_cursors(&self) -> Vec<Option<Vec<u8>>> {
            self.inner.lock().unwrap().observed_scan_cursors.clone()
        }

        fn cleanups(&self) -> usize {
            self.inner.lock().unwrap().cleanups
        }
    }

    #[async_trait]
    impl OnlineIndexSource for SimulatedTableAndIndexes {
        async fn current_head(&self) -> Result<Version> {
            Ok(self.inner.lock().unwrap().head)
        }

        async fn scan_snapshot_chunk(
            &self,
            _table: &TableRef,
            snapshot_cut: Version,
            after_cursor: Option<&[u8]>,
            max_rows: usize,
            max_bytes: usize,
        ) -> Result<BackfillChunk> {
            let mut state = self.inner.lock().unwrap();
            state.scan_chunks_served += 1;
            let chunk_ordinal = state.scan_chunks_served;
            state.observed_scan_cursors.push(after_cursor.map(ToOwned::to_owned));

            if let Some((target, err)) = &state.fail_on_scan_chunk
                && *target == chunk_ordinal
            {
                return Err(err.clone());
            }

            let mut rows = Vec::new();
            let mut total_bytes = 0usize;
            let mut more_remaining = false;

            for (pk, versions) in &state.history {
                if let Some(cursor) = after_cursor
                    && pk.as_slice() <= cursor
                {
                    continue;
                }
                let Some(latest) = versions.iter().rfind(|v| v.version <= snapshot_cut) else {
                    continue;
                };
                let Some((index_key, payload)) = &latest.live else {
                    continue;
                };
                let row = BackfillRow {
                    primary_key: pk.clone(),
                    index_key: index_key.clone(),
                    payload: payload.clone(),
                    version: latest.version,
                };
                let row_bytes = row.encoded_byte_size();
                if !rows.is_empty() && (rows.len() >= max_rows || total_bytes + row_bytes > max_bytes) {
                    more_remaining = true;
                    break;
                }
                total_bytes += row_bytes;
                rows.push(row);
            }

            if let Some(mut hook) = state.on_scan_chunk.take() {
                hook(&mut state, chunk_ordinal);
                state.on_scan_chunk = Some(hook);
            }

            Ok(BackfillChunk { rows, exhausted: !more_remaining })
        }

        async fn read_delta_batch(
            &self,
            _table: &TableRef,
            after_cut: Version,
            up_to_cut: Version,
            max_events: usize,
        ) -> Result<DeltaBatch> {
            let state = self.inner.lock().unwrap();
            let matching: Vec<DeltaEvent> = state
                .deltas
                .iter()
                .filter(|e| e.version > after_cut && e.version <= up_to_cut)
                .cloned()
                .collect();

            if matching.len() <= max_events {
                return Ok(DeltaBatch { events: matching, through: up_to_cut });
            }

            // Cut batch on a whole-version boundary so no version is split across batches.
            let mut cutoff = max_events;
            let boundary_version = matching[cutoff - 1].version;
            while cutoff < matching.len() && matching[cutoff].version == boundary_version {
                cutoff += 1;
            }
            let events = matching[..cutoff].to_vec();
            let through = events.last().map_or(up_to_cut, |e| e.version);
            Ok(DeltaBatch { events, through })
        }
    }

    #[async_trait]
    impl OnlineIndexSink for SimulatedTableAndIndexes {
        async fn apply_backfill_chunk(&self, index_id: &IndexId, rows: &[BackfillRow]) -> Result<()> {
            let mut state = self.inner.lock().unwrap();
            let table = state.indexes.entry(index_id.clone()).or_default();
            for row in rows {
                table.apply_backfill_row(row);
            }
            Ok(())
        }

        async fn apply_delta_batch(&self, index_id: &IndexId, events: &[DeltaEvent]) -> Result<()> {
            let mut state = self.inner.lock().unwrap();
            let table = state.indexes.entry(index_id.clone()).or_default();
            for event in events {
                table.apply_delta_event(event);
            }
            Ok(())
        }

        async fn compute_staged_root_digest(&self, index_id: &IndexId) -> Result<Digest> {
            let state = self.inner.lock().unwrap();
            Ok(state.indexes.get(index_id).map_or_else(
                || VersionedIndexTable::new().root_digest(),
                VersionedIndexTable::root_digest,
            ))
        }

        async fn try_atomic_cutover(
            &self,
            index_id: &IndexId,
            _table: &TableRef,
            cutover_cut: Version,
            root_digest: Digest,
        ) -> Result<CutoverAttempt> {
            let mut state = self.inner.lock().unwrap();
            state.cutover_attempts += 1;
            let attempt = state.cutover_attempts;
            if let Some(mut hook) = state.on_cutover_attempt.take() {
                hook(&mut state, attempt);
                state.on_cutover_attempt = Some(hook);
            }
            if state.head > cutover_cut {
                return Ok(CutoverAttempt::HeadAdvanced(state.head));
            }
            let index = state.indexes.entry(index_id.clone()).or_default();
            assert_eq!(index.root_digest(), root_digest, "cutover digest must match staged root");
            index.activate_at(cutover_cut);
            Ok(CutoverAttempt::Committed)
        }

        async fn cleanup_staged(&self, index_id: &IndexId) -> Result<()> {
            let mut state = self.inner.lock().unwrap();
            state.indexes.remove(index_id);
            state.cleanups += 1;
            Ok(())
        }
    }

    fn pk(i: u32) -> Vec<u8> {
        format!("pk-{i:06}").into_bytes()
    }

    fn idx_key(bucket: u32) -> Vec<u8> {
        format!("cat-{bucket:03}").into_bytes()
    }

    fn seed_rows(sim: &SimulatedTableAndIndexes, count: u32) -> Version {
        let mut batch = Vec::with_capacity(count as usize);
        for i in 0..count {
            batch.push((
                pk(i),
                DeltaMutationKind::Put {
                    index_key: idx_key(i % 25),
                    payload: format!("initial-{i}").into_bytes(),
                },
            ));
        }
        sim.commit_batch(batch)
    }

    #[tokio::test]
    async fn paced_backfill_over_1200_rows_with_concurrent_mutations_and_cutover_retry_matches_fresh_build() {
        let sim = SimulatedTableAndIndexes::new();
        let start_cut = seed_rows(&sim, 1_200);
        assert_eq!(start_cut, Version(1));

        // Inject concurrent Put, Update, Delete, and Erase mutations during backfill chunks.
        sim.set_on_scan_chunk(|state, chunk_num| match chunk_num {
            2 => {
                // Concurrent updates & deletes on rows already scanned AND rows not yet scanned.
                let mut muts = Vec::new();
                for i in 0..40u32 {
                    muts.push((
                        pk(i * 10),
                        DeltaMutationKind::Update {
                            index_key: idx_key(99),
                            payload: format!("updated-chunk2-{i}").into_bytes(),
                        },
                    ));
                }
                for i in 0..30u32 {
                    muts.push((pk(i * 15 + 1), DeltaMutationKind::Delete));
                }
                SimulatedTableAndIndexes::commit_batch_locked(state, muts);
            }
            5 => {
                // Concurrent erases + brand-new inserts.
                let mut muts = Vec::new();
                for i in 0..25u32 {
                    muts.push((pk(i * 20 + 2), DeltaMutationKind::Erase));
                }
                for i in 1_200..1_260u32 {
                    muts.push((
                        pk(i),
                        DeltaMutationKind::Put {
                            index_key: idx_key(77),
                            payload: format!("new-during-backfill-{i}").into_bytes(),
                        },
                    ));
                }
                SimulatedTableAndIndexes::commit_batch_locked(state, muts);
            }
            _ => {}
        });

        // Also inject a concurrent write arriving RIGHT during the first atomic cutover attempt!
        sim.set_on_cutover_attempt(|state, attempt| {
            if attempt == 1 {
                SimulatedTableAndIndexes::commit_batch_locked(
                    state,
                    vec![
                        (
                            pk(1_260),
                            DeltaMutationKind::Put {
                                index_key: idx_key(88),
                                payload: b"arrived-during-cutover-prep".to_vec(),
                            },
                        ),
                        (pk(500), DeltaMutationKind::Delete),
                    ],
                );
            }
        });

        let clock = CountingInstantClock::new();
        let gov = SharedQosGovernor::new(ResourceCapacities {
            memory_bytes: 16 << 20,
            cpu_work_units: 1_000,
            log_append_bytes_per_sec: 16 << 20,
            active_requests: 64,
        });
        let bg_tenant = DatabaseId::from_log_number(9_001);
        let fg_tenant = DatabaseId::from_log_number(1);
        gov.register(fg_tenant, TenantQos { weight: 10, min_share: 0.7, max_burst: 1.0 });

        let pacing = BackfillPacing {
            max_rows_per_chunk: 100,
            max_bytes_per_chunk: 64 * 1024,
            min_inter_chunk_delay: Duration::from_millis(2),
            checkpoint_every_chunks: 1,
            max_delta_events_per_batch: 64,
            max_cutover_retries: 8,
        };
        let qos = BackgroundQosBudget::background(
            Arc::clone(&gov),
            bg_tenant,
            ResourceDemand {
                memory_bytes: 1 << 20,
                cpu_work_units: 50,
                log_append_bytes_per_sec: 0,
                active_requests: 1,
            },
        );
        let builder = OnlineIndexBuilder::new(pacing)
            .unwrap()
            .with_clock(Arc::clone(&clock) as Arc<dyn Monotonic>)
            .with_qos(qos);

        let store = InMemoryIndexBuildStore::new();
        let index_id = IndexId::new("idx_orders_category");
        let table = TableRef::new("public", "orders");
        let cancel = CancellationToken::new();

        // Foreground lease stays admitted throughout without any stall.
        let fg_lease = gov
            .admit_lease(
                fg_tenant,
                ResourceDemand {
                    memory_bytes: 8 << 20,
                    cpu_work_units: 500,
                    log_append_bytes_per_sec: 0,
                    active_requests: 10,
                },
            )
            .unwrap();

        let report = builder
            .build_or_resume(index_id.clone(), table.clone(), sim.as_ref(), sim.as_ref(), &store, &cancel)
            .await
            .unwrap();

        drop(fg_lease);

        assert!(!report.resumed_from_checkpoint);
        assert_eq!(report.rows_indexed, 1_200);
        assert_eq!(report.chunks_completed, 12);
        assert!(report.delta_events_applied >= 157);
        assert_eq!(report.cutover_retries, 1, "must incrementally re-tail once after cutover race");
        assert!(clock.sleeps() >= 11, "must pace between chunks");

        // Verify bit-for-bit equivalence with a fresh full-table build at active_since_cut!
        let fresh = sim.fresh_full_table_build(report.active_since_cut);
        let built = sim.index_clone(&index_id).unwrap();

        // Invisible before cutover_cut, 100% consistent at and after cutover_cut.
        let before_cut = Version(report.active_since_cut.0 - 1);
        assert!(!built.is_visible_at(before_cut));
        assert_eq!(built.visible_entries_at(before_cut), None);
        assert_eq!(built.lookup_at(before_cut, &idx_key(88)), None);

        assert!(built.is_visible_at(report.active_since_cut));
        assert_eq!(
            built.visible_entries_at(report.active_since_cut).unwrap(),
            *fresh.canonical_entries(),
            "online index contents must match fresh full-table build bit-for-bit"
        );
        assert_eq!(built.root_digest(), fresh.root_digest());
        assert_eq!(report.root_digest, Some(fresh.root_digest()));

        // Verify background QoS lease was cleanly released.
        assert_eq!(gov.stats(bg_tenant).unwrap().usage, ResourceDemand::default());

        // Re-running build_or_resume after Active is idempotent.
        let idempotent = builder
            .build_or_resume(index_id, table, sim.as_ref(), sim.as_ref(), &store, &cancel)
            .await
            .unwrap();
        assert!(idempotent.resumed_from_checkpoint);
        assert_eq!(idempotent.active_since_cut, report.active_since_cut);
    }

    #[tokio::test]
    async fn mid_backfill_crash_resumes_from_exact_persisted_cursor_with_identical_final_index() {
        let sim = SimulatedTableAndIndexes::new();
        let start_cut = seed_rows(&sim, 1_050);
        assert_eq!(start_cut, Version(1));

        // Concurrent mutations committed DURING backfill (on chunk 2, before the crash at chunk 5).
        sim.set_on_scan_chunk(|state, chunk_num| {
            if chunk_num == 2 {
                SimulatedTableAndIndexes::commit_batch_locked(
                    state,
                    vec![
                        (
                            pk(10),
                            DeltaMutationKind::Update {
                                index_key: idx_key(42),
                                payload: b"post-start-update".to_vec(),
                            },
                        ),
                        (pk(700), DeltaMutationKind::Delete),
                        (pk(850), DeltaMutationKind::Erase),
                    ],
                );
            }
        });

        // Inject a transient crash/unavailability on chunk #5 (after 4 chunks = 400 rows persisted!).
        sim.set_fail_on_scan_chunk(
            5,
            Anomaly::from_code(
                Code::new("test/worker-crash", Kind::Unavailable(UnavailableKind::Unavailable)),
                "Simulated worker crash mid-backfill",
            ),
        );

        let clock = CountingInstantClock::new();
        let pacing = BackfillPacing {
            max_rows_per_chunk: 100,
            max_bytes_per_chunk: 64 * 1024,
            min_inter_chunk_delay: Duration::ZERO,
            checkpoint_every_chunks: 1,
            max_delta_events_per_batch: 128,
            max_cutover_retries: 8,
        };
        let builder = OnlineIndexBuilder::new(pacing)
            .unwrap()
            .with_clock(Arc::clone(&clock) as Arc<dyn Monotonic>);
        let store = InMemoryIndexBuildStore::new();
        let index_id = IndexId::new("idx_resumable_test");
        let table = TableRef::new("public", "events");
        let cancel = CancellationToken::new();

        // Worker #1 runs and crashes at chunk 5.
        let crash_err = builder
            .build_or_resume(index_id.clone(), table.clone(), sim.as_ref(), sim.as_ref(), &store, &cancel)
            .await
            .unwrap_err();
        assert_eq!(crash_err.category(), AnomalyCategory::Unavailable);

        // Inspect persisted checkpoint: must be Backfilling at exact cursor pk(399) with 400 rows indexed!
        let persisted = store.load_checkpoint(&index_id).await.unwrap().unwrap();
        match &persisted.phase {
            IndexBuildPhase::Backfilling { cursor, rows_indexed, chunks_completed, .. } => {
                assert_eq!(cursor.as_deref(), Some(pk(399).as_slice()));
                assert_eq!(*rows_indexed, 400);
                assert_eq!(*chunks_completed, 4);
            }
            other => panic!("expected Backfilling checkpoint after crash, got {other:?}"),
        }

        // Clear fault and commit additional mutations while worker is down.
        sim.clear_fail_on_scan_chunk();
        sim.commit_batch(vec![
            (
                pk(1_050),
                DeltaMutationKind::Put {
                    index_key: idx_key(11),
                    payload: b"inserted-during-downtime".to_vec(),
                },
            ),
            (pk(200), DeltaMutationKind::Erase),
        ]);

        // Worker #2 restarts from the persisted checkpoint!
        let report = builder
            .build_or_resume(index_id.clone(), table.clone(), sim.as_ref(), sim.as_ref(), &store, &cancel)
            .await
            .unwrap();

        assert!(report.resumed_from_checkpoint);
        assert_eq!(report.start_cut, Version(1));
        assert_eq!(report.rows_indexed, 1_050);
        assert_eq!(report.chunks_completed, 11);
        assert_eq!(report.delta_events_applied, 5);

        // Prove Worker #2 resumed strictly from pk(399) with ZERO restart-from-zero!
        let cursors = sim.observed_scan_cursors();
        // Chunks 1..=4 succeeded (None, pk(99), pk(199), pk(299)), chunk 5 failed at pk(399),
        // then Worker #2 resumed directly at pk(399) (never requesting None again!).
        assert_eq!(cursors[0], None);
        assert_eq!(cursors[4], Some(pk(399)));
        assert_eq!(cursors[5], Some(pk(399)));
        assert!(!cursors[5..].iter().any(Option::is_none), "must never restart backfill from zero");

        // Final index matches a fresh full-table build bit-for-bit!
        let fresh = sim.fresh_full_table_build(report.active_since_cut);
        let built = sim.index_clone(&index_id).unwrap();
        assert_eq!(built.root_digest(), fresh.root_digest());
        assert_eq!(
            built.visible_entries_at(report.active_since_cut).unwrap(),
            *fresh.canonical_entries()
        );
    }

    #[tokio::test]
    async fn crash_in_ready_for_cutover_resumes_incrementally_after_downtime_writes() {
        let sim = SimulatedTableAndIndexes::new();
        let start_cut = seed_rows(&sim, 200);
        assert_eq!(start_cut, Version(1));

        // First backfill all 200 rows into staged index and persist a ReadyForCutover checkpoint at Version(1).
        let store = InMemoryIndexBuildStore::new();
        let index_id = IndexId::new("idx_ready_crash_resume");
        let table = TableRef::new("public", "ledger");
        let chunk = sim.scan_snapshot_chunk(&table, start_cut, None, 1_000, 1 << 20).await.unwrap();
        sim.apply_backfill_chunk(&index_id, &chunk.rows).await.unwrap();
        let digest = sim.compute_staged_root_digest(&index_id).await.unwrap();

        let mut sm = IndexBuildStateMachine::plan(index_id.clone(), table.clone(), start_cut).unwrap();
        sm.advance_chunk(chunk.rows.last().map(|r| r.primary_key.clone()), 200, 4_096).unwrap();
        sm.begin_catchup().unwrap();
        sm.mark_ready_for_cutover(start_cut, digest).unwrap();
        store.save_checkpoint(&sm.checkpoint()).await.unwrap();

        // Worker crashed right before atomic cutover; during downtime new writes advance head!
        sim.commit_batch(vec![
            (
                pk(200),
                DeltaMutationKind::Put {
                    index_key: idx_key(5),
                    payload: b"downtime-put".to_vec(),
                },
            ),
            (pk(50), DeltaMutationKind::Delete),
        ]);

        let clock = CountingInstantClock::new();
        let builder = OnlineIndexBuilder::new(BackfillPacing {
            min_inter_chunk_delay: Duration::ZERO,
            ..BackfillPacing::default()
        })
        .unwrap()
        .with_clock(Arc::clone(&clock) as Arc<dyn Monotonic>);
        let cancel = CancellationToken::new();

        let report = builder
            .build_or_resume(index_id.clone(), table, sim.as_ref(), sim.as_ref(), &store, &cancel)
            .await
            .unwrap();

        assert!(report.resumed_from_checkpoint);
        assert_eq!(report.cutover_retries, 1);
        assert_eq!(report.delta_events_applied, 2);
        assert_eq!(report.active_since_cut, Version(2));
        // Zero snapshot re-scans occurred!
        assert_eq!(sim.observed_scan_cursors().len(), 1);

        let fresh = sim.fresh_full_table_build(Version(2));
        let built = sim.index_clone(&index_id).unwrap();
        assert_eq!(built.root_digest(), fresh.root_digest());
        assert_eq!(built.visible_entries_at(Version(2)).unwrap(), *fresh.canonical_entries());
    }

    #[test]
    fn stale_backfill_row_never_overwrites_or_resurrects_newer_update_delete_or_erase() {
        let mut table = VersionedIndexTable::new();

        // Suppose a newer Update at version 200 and Delete at version 205 and Erase at version 210
        // are applied BEFORE stale snapshot backfill rows at version 100 arrive.
        assert_eq!(
            table.apply_delta_event(&DeltaEvent {
                version: Version(200),
                ordinal: 1,
                primary_key: pk(1),
                kind: DeltaMutationKind::Update {
                    index_key: idx_key(9),
                    payload: b"newer-v200".to_vec(),
                },
            }),
            ApplyOutcome::Applied
        );
        assert_eq!(
            table.apply_delta_event(&DeltaEvent {
                version: Version(205),
                ordinal: 1,
                primary_key: pk(2),
                kind: DeltaMutationKind::Delete,
            }),
            ApplyOutcome::Applied
        );
        assert_eq!(
            table.apply_delta_event(&DeltaEvent {
                version: Version(210),
                ordinal: 1,
                primary_key: pk(3),
                kind: DeltaMutationKind::Erase,
            }),
            ApplyOutcome::Applied
        );

        // Now older backfill snapshot rows at version 100 arrive -> ALL MUST BE IGNORED!
        assert_eq!(
            table.apply_backfill_row(&BackfillRow {
                primary_key: pk(1),
                index_key: idx_key(1),
                payload: b"stale-v100".to_vec(),
                version: Version(100),
            }),
            ApplyOutcome::IgnoredStale
        );
        assert_eq!(
            table.apply_backfill_row(&BackfillRow {
                primary_key: pk(2),
                index_key: idx_key(2),
                payload: b"deleted-v100".to_vec(),
                version: Version(100),
            }),
            ApplyOutcome::IgnoredStale
        );
        assert_eq!(
            table.apply_backfill_row(&BackfillRow {
                primary_key: pk(3),
                index_key: idx_key(3),
                payload: b"erased-v100".to_vec(),
                version: Version(100),
            }),
            ApplyOutcome::IgnoredStale
        );

        // Activate at version 210: only pk(1) with newer-v200 is visible; pk(2) and pk(3) are NEVER resurrected!
        table.activate_at(Version(210));
        assert_eq!(table.lookup_at(Version(209), &idx_key(9)), None);
        assert_eq!(
            table.lookup_at(Version(210), &idx_key(9)),
            Some(vec![(pk(1), b"newer-v200".to_vec())])
        );
        assert_eq!(table.lookup_at(Version(210), &idx_key(1)), Some(vec![]));
        assert_eq!(table.lookup_at(Version(210), &idx_key(2)), Some(vec![]));
        assert_eq!(table.lookup_at(Version(210), &idx_key(3)), Some(vec![]));
        assert_eq!(table.live_len(), 1);
    }

    #[tokio::test]
    async fn fatal_error_and_explicit_abort_clean_up_staged_artefacts_and_keep_index_invisible() {
        let sim = SimulatedTableAndIndexes::new();
        seed_rows(&sim, 300);

        // Fatal fault on chunk 2 triggers automatic abort + staged cleanup.
        sim.set_fail_on_scan_chunk(
            2,
            Anomaly::from_code(
                Code::new("test/corrupt-page", Kind::Fault(FaultKind::Internal)),
                "Unrecoverable page checksum mismatch",
            ),
        );

        let clock = CountingInstantClock::new();
        let builder = OnlineIndexBuilder::new(BackfillPacing {
            max_rows_per_chunk: 100,
            min_inter_chunk_delay: Duration::ZERO,
            ..BackfillPacing::default()
        })
        .unwrap()
        .with_clock(Arc::clone(&clock) as Arc<dyn Monotonic>);
        let store = InMemoryIndexBuildStore::new();
        let index_id = IndexId::new("idx_fatal_abort");
        let table = TableRef::new("public", "items");
        let cancel = CancellationToken::new();

        let err = builder
            .build_or_resume(index_id.clone(), table.clone(), sim.as_ref(), sim.as_ref(), &store, &cancel)
            .await
            .unwrap_err();
        assert_eq!(err.category(), AnomalyCategory::Fault);
        assert_eq!(sim.cleanups(), 1, "staged artefacts must be cleaned up on fatal abort");
        assert!(sim.index_clone(&index_id).is_none());

        let cp = store.load_checkpoint(&index_id).await.unwrap().unwrap();
        assert!(matches!(cp.phase, IndexBuildPhase::Aborted { .. }));
        assert!(!cp.phase.is_serving_at(Version(999)));

        // Subsequent attempts to resume an aborted build refuse cleanly.
        let retry_err = builder
            .build_or_resume(index_id, table.clone(), sim.as_ref(), sim.as_ref(), &store, &cancel)
            .await
            .unwrap_err();
        assert_eq!(retry_err.code, crate::errors::ONLINE_INDEX_ABORTED);

        // Explicit abort on a cancelled (mid-backfill) build also cleans up staged state.
        sim.clear_fail_on_scan_chunk();
        let index_id_2 = IndexId::new("idx_explicit_abort");
        let cancel_2 = CancellationToken::new();
        let cancelled_after_chunk_1 = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&cancelled_after_chunk_1);
        let cancel_hook = cancel_2.clone();
        sim.set_on_scan_chunk(move |_, _| {
            if !flag.swap(true, Ordering::SeqCst) {
                cancel_hook.cancel();
            }
        });
        let cancel_err = builder
            .build_or_resume(index_id_2.clone(), table, sim.as_ref(), sim.as_ref(), &store, &cancel_2)
            .await
            .unwrap_err();
        assert_eq!(cancel_err.code, crate::errors::CAPTURED);
        assert!(sim.index_clone(&index_id_2).is_some(), "cancel keeps staged state for resume");

        let aborted = builder
            .abort_build(&index_id_2, "operator cancelled index creation", sim.as_ref(), &store)
            .await
            .unwrap();
        assert!(matches!(aborted.phase, IndexBuildPhase::Aborted { .. }));
        assert!(sim.index_clone(&index_id_2).is_none(), "explicit abort must clean up staged state");
        assert_eq!(sim.cleanups(), 2);
    }

    #[tokio::test]
    async fn qos_governor_throttles_background_backfill_under_foreground_saturation_without_stalling_foreground() {
        let sim = SimulatedTableAndIndexes::new();
        seed_rows(&sim, 250);

        let gov = SharedQosGovernor::new(ResourceCapacities {
            memory_bytes: 1_000,
            cpu_work_units: 100,
            log_append_bytes_per_sec: 1_000,
            active_requests: 10,
        });
        let fg = DatabaseId::from_log_number(1);
        let bg = DatabaseId::from_log_number(2);
        gov.register(fg, TenantQos { weight: 10, min_share: 0.8, max_burst: 1.0 });

        // Saturate foreground CPU capacity temporarily so background must back off until foreground releases!
        let fg_burst = gov
            .admit_lease(
                fg,
                ResourceDemand {
                    memory_bytes: 950,
                    cpu_work_units: 95,
                    log_append_bytes_per_sec: 0,
                    active_requests: 9,
                },
            )
            .unwrap();

        let clock = CountingInstantClock::new();
        let mut qos = BackgroundQosBudget::background(
            Arc::clone(&gov),
            bg,
            ResourceDemand {
                memory_bytes: 100,
                cpu_work_units: 10,
                log_append_bytes_per_sec: 0,
                active_requests: 1,
            },
        );
        qos.backoff_delay = Duration::from_millis(1);
        qos.max_backoff_retries = 3;

        let builder = OnlineIndexBuilder::new(BackfillPacing {
            max_rows_per_chunk: 100,
            min_inter_chunk_delay: Duration::ZERO,
            ..BackfillPacing::default()
        })
        .unwrap()
        .with_clock(Arc::clone(&clock) as Arc<dyn Monotonic>)
        .with_qos(qos);

        let store = InMemoryIndexBuildStore::new();
        let index_id = IndexId::new("idx_qos_throttled");
        let table = TableRef::new("public", "metrics");
        let cancel = CancellationToken::new();

        // While foreground saturates node capacity, background backs off and returns Busy without aborting.
        let throttled = builder
            .build_or_resume(index_id.clone(), table.clone(), sim.as_ref(), sim.as_ref(), &store, &cancel)
            .await
            .unwrap_err();
        assert_eq!(throttled.category(), AnomalyCategory::Busy);
        assert!(matches!(
            store.load_checkpoint(&index_id).await.unwrap().unwrap().phase,
            IndexBuildPhase::Planned { .. }
        ));

        // Once foreground releases headroom, background resumes seamlessly and completes!
        drop(fg_burst);
        let report = builder
            .build_or_resume(index_id, table, sim.as_ref(), sim.as_ref(), &store, &cancel)
            .await
            .unwrap();
        assert!(report.resumed_from_checkpoint);
        assert_eq!(report.rows_indexed, 250);
    }
}
