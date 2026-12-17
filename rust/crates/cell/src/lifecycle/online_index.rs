//! Control-plane online index build coordination over [`OnlineIndexBuilder`].
//!
//! Object roles:
//! - [`RegisterIndexBuildStore`]: Passive Object persisting self-authenticating [`IndexBuildCheckpoint`] bytes in
//!   the cell's [`RegisterStore`] under tagged CAS with monotonic `checkpoint_seq` and terminal-phase immutability.
//! - [`OnlineIndexBackend`]: Passive narrow port opening the serving database's [`OnlineIndexSource`] and
//!   [`OnlineIndexSink`] without pausing foreground traffic.
//! - [`OnlineIndexCoordinator`]: Monitor Object and region owner driving background [`OnlineIndexBuilder`] tasks
//!   under [`SharedQosGovernor`] (`BackgroundQosBudget`), exposing durable status, idempotent resume, clean abort,
//!   and structured cancellation on drop/shutdown.

use std::{
    collections::BTreeMap,
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use parking_lot::{Mutex, RwLock};
use rtdb_budget::qos::{ResourceCapacities, ResourceDemand, SharedQosGovernor};
use rtdb_catalog::{
    IndexBuildCheckpoint, IndexBuildPhase, IndexBuildStateMachine, IndexId,
    index_build::INVALID_TRANSITION,
};
use rtdb_effects::Monotonic;
use rtdb_maintenance::online_index::{
    BackfillChunk, BackfillPacing, BackfillRow, BackgroundQosBudget, CutoverAttempt, DeltaBatch,
    DeltaEvent, IndexBuildStore, OnlineIndexBuildReport, OnlineIndexBuilder, OnlineIndexSink,
    OnlineIndexSource,
};
use rtdb_store::register::{CasOutcome, Cell, Db, RegisterStore};
use rtdb_value::{
    coord::{DatabaseId, Version},
    error::{Anomaly, Result},
    hash::Digest,
    id::TableRef,
};
use sha2::{Digest as _, Sha256};
use tokio::sync::{Mutex as AsyncMutex, watch};
use tokio_util::sync::CancellationToken;

use crate::admin::OnlineIndexStatusView;

const CHECKPOINT_CAS_ATTEMPTS: usize = 8;

/// Passive narrow port connecting the control plane to one database's live snapshot/delta source and staged/active
/// index sink.
pub trait OnlineIndexBackend: Send + Sync {
    fn open(&self, db: Db) -> Result<(Arc<dyn OnlineIndexSource>, Arc<dyn OnlineIndexSink>)>;
}

/// Passive [`IndexBuildStore`] persisting canonical [`IndexBuildCheckpoint`] records in the cell's [`RegisterStore`]
/// under tagged compare-and-swap.
#[derive(Clone)]
pub struct RegisterIndexBuildStore {
    registers: RegisterStore,
    cell: Cell,
    db: Db,
}

impl RegisterIndexBuildStore {
    pub fn new(registers: RegisterStore, cell: Cell, db: Db) -> Self {
        Self { registers, cell, db }
    }

    pub fn checkpoint_key(&self, index_id: &IndexId) -> String {
        let db_hex = rtdb_value::ordered_hex::hex_bytes(self.db.0.as_bytes());
        let id_hash = rtdb_value::ordered_hex::hex_bytes(&Sha256::digest(index_id.as_str().as_bytes()));
        format!("online-index/{}/{db_hex}/{id_hash}", self.cell.as_str())
    }

    /// Creates the initial `Planned` checkpoint only if no checkpoint exists yet for this `(cell, db, index_id)`.
    pub async fn create_initial_checkpoint(&self, checkpoint: &IndexBuildCheckpoint) -> Result<()> {
        checkpoint.validate()?;
        let key = self.checkpoint_key(checkpoint.phase.index_id());
        let encoded = checkpoint.encode_bytes();
        match self.registers.create(&key, encoded).await? {
            CasOutcome::Applied(_) => Ok(()),
            CasOutcome::Conflict => Err(Anomaly::from_code(
                rtdb_cell_records::errors::LIFECYCLE_CONFLICT,
                format!("Online index build {} already exists", checkpoint.phase.index_id()),
            )),
        }
    }
}

#[async_trait]
impl IndexBuildStore for RegisterIndexBuildStore {
    async fn load_checkpoint(&self, index_id: &IndexId) -> Result<Option<IndexBuildCheckpoint>> {
        let key = self.checkpoint_key(index_id);
        let Some((bytes, _)) = self.registers.get_tagged(&key).await? else {
            return Ok(None);
        };
        Ok(Some(IndexBuildCheckpoint::decode_bytes(&bytes)?))
    }

    async fn save_checkpoint(&self, checkpoint: &IndexBuildCheckpoint) -> Result<()> {
        checkpoint.validate()?;
        let key = self.checkpoint_key(checkpoint.phase.index_id());
        let encoded = checkpoint.encode_bytes();

        for _ in 0..CHECKPOINT_CAS_ATTEMPTS {
            match self.registers.get_tagged(&key).await? {
                None => match self.registers.create(&key, encoded.clone()).await? {
                    CasOutcome::Applied(_) => return Ok(()),
                    CasOutcome::Conflict => continue,
                },
                Some((existing_bytes, tag)) => {
                    let existing = IndexBuildCheckpoint::decode_bytes(&existing_bytes)?;
                    if existing == *checkpoint {
                        return Ok(());
                    }
                    if existing.phase.is_terminal() {
                        return Err(Anomaly::from_code(
                            INVALID_TRANSITION,
                            format!(
                                "Cannot overwrite terminal online index checkpoint {} (phase: {})",
                                checkpoint.phase.index_id(),
                                existing.phase.phase_name()
                            ),
                        ));
                    }
                    if checkpoint.checkpoint_seq < existing.checkpoint_seq {
                        return Err(Anomaly::from_code(
                            INVALID_TRANSITION,
                            format!(
                                "Checkpoint sequence regression for {}: {} < {}",
                                checkpoint.phase.index_id(),
                                checkpoint.checkpoint_seq,
                                existing.checkpoint_seq
                            ),
                        ));
                    }
                    match self.registers.replace(&key, &tag, encoded.clone()).await? {
                        CasOutcome::Applied(_) => return Ok(()),
                        CasOutcome::Conflict => continue,
                    }
                }
            }
        }

        Err(Anomaly::from_code(
            rtdb_maintenance::errors::ONLINE_INDEX_CUTOVER_CONTENTION,
            format!(
                "Contended persisting online index checkpoint for {}",
                checkpoint.phase.index_id()
            ),
        ))
    }
}

/// Sealed observation of a background online index build task managed by [`OnlineIndexCoordinator`].
#[derive(Clone, Debug)]
pub enum OnlineIndexRunState {
    Running,
    Completed(OnlineIndexBuildReport),
    Cancelled,
    Aborted(IndexBuildCheckpoint),
    Failed(Anomaly),
}

#[derive(Clone, Debug)]
struct QosSettings {
    governor: Arc<SharedQosGovernor>,
    chunk_demand: ResourceDemand,
    backoff_delay: Duration,
    max_backoff_retries: u32,
}

impl QosSettings {
    fn from_governor(governor: Arc<SharedQosGovernor>) -> Self {
        Self {
            governor,
            chunk_demand: default_chunk_demand(ResourceCapacities::default()),
            backoff_delay: Duration::from_millis(5),
            max_backoff_retries: 256,
        }
    }
}

fn default_chunk_demand(cap: ResourceCapacities) -> ResourceDemand {
    ResourceDemand {
        memory_bytes: (cap.memory_bytes / 64).clamp(1, 1 << 20),
        cpu_work_units: (cap.cpu_work_units / 20).max(1),
        log_append_bytes_per_sec: 0,
        active_requests: 1,
    }
}

struct OnlineIndexJob {
    cancel: CancellationToken,
    state_tx: watch::Sender<OnlineIndexRunState>,
    state_rx: watch::Receiver<OnlineIndexRunState>,
    handle: AsyncMutex<Option<tokio::task::JoinHandle<()>>>,
}

/// Monitor Object and region owner coordinating online zero-stall index builds for one cell.
///
/// Every background [`OnlineIndexBuilder`] runs under a child [`CancellationToken`] and [`BackgroundQosBudget`].
/// Dropping or shutting down the coordinator cancels all child tokens cleanly, preserving persisted checkpoints
/// so a restarted control process resumes from the exact persisted cursor without restarting from zero.
pub struct OnlineIndexCoordinator {
    cell: Cell,
    registers: RegisterStore,
    clock: Arc<dyn Monotonic>,
    qos: RwLock<QosSettings>,
    backend: RwLock<Option<Arc<dyn OnlineIndexBackend>>>,
    shutdown: CancellationToken,
    jobs: Arc<Mutex<BTreeMap<(Db, IndexId), Arc<OnlineIndexJob>>>>,
}

impl Drop for OnlineIndexCoordinator {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

impl OnlineIndexCoordinator {
    pub fn new(cell: Cell, registers: RegisterStore, clock: Arc<dyn Monotonic>) -> Self {
        let governor = SharedQosGovernor::new(ResourceCapacities::default());
        Self {
            cell,
            registers,
            clock,
            qos: RwLock::new(QosSettings::from_governor(governor)),
            backend: RwLock::new(None),
            shutdown: CancellationToken::new(),
            jobs: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    /// Installs the database backend supplying snapshot backfill chunks, live delta streams, and atomic cutover.
    pub fn install_backend(&self, backend: Arc<dyn OnlineIndexBackend>) {
        *self.backend.write() = Some(backend);
    }

    /// Binds this coordinator to a shared [`SharedQosGovernor`] so background index backfill shares DRF budgets
    /// with interactive foreground traffic.
    pub fn set_qos_governor(&self, governor: Arc<SharedQosGovernor>) {
        *self.qos.write() = QosSettings::from_governor(governor);
    }

    /// Configures explicit QoS governor, per-chunk demand, and throttle backoff parameters.
    pub fn configure_qos(
        &self,
        governor: Arc<SharedQosGovernor>,
        chunk_demand: ResourceDemand,
        backoff_delay: Duration,
        max_backoff_retries: u32,
    ) {
        *self.qos.write() = QosSettings {
            governor,
            chunk_demand,
            backoff_delay,
            max_backoff_retries,
        };
    }

    pub fn qos_governor(&self) -> Arc<SharedQosGovernor> {
        Arc::clone(&self.qos.read().governor)
    }

    pub fn store_for(&self, db: Db) -> RegisterIndexBuildStore {
        RegisterIndexBuildStore::new(self.registers.clone(), self.cell.clone(), db)
    }

    /// Signals all running background builds to cancel without blocking or aborting their persisted checkpoints.
    pub fn cancel_all(&self) {
        self.shutdown.cancel();
    }

    /// Cancels all running background builds cleanly without aborting their persisted checkpoints.
    pub async fn shutdown(&self) {
        self.shutdown.cancel();
        let active: Vec<Arc<OnlineIndexJob>> = {
            let guard = self.jobs.lock();
            guard.values().cloned().collect::<Vec<_>>()
        };
        for job in active {
            let handle = job.handle.lock().await.take();
            if let Some(handle) = handle {
                let _ = handle.await;
            }
        }
        self.jobs.lock().clear();
    }

    /// Plans a new online index build, persists its initial `Planned` checkpoint, and launches the background
    /// [`OnlineIndexBuilder`] task under [`BackgroundQosBudget`].
    pub async fn start_build(
        &self,
        db: Db,
        index_id: IndexId,
        table: TableRef,
        pacing: BackfillPacing,
    ) -> Result<OnlineIndexStatusView> {
        pacing.validate()?;
        let backend = self.require_backend()?;
        let (source, sink) = backend.open(db)?;
        let store = self.store_for(db);

        let start_cut = source.current_head().await?;
        let sm = IndexBuildStateMachine::plan(index_id.clone(), table.clone(), start_cut)?;
        let initial = sm.checkpoint();
        store.create_initial_checkpoint(&initial).await?;

        self.launch_worker(db, index_id, table, pacing, source, sink, store, true)?;
        Ok(OnlineIndexStatusView::from_checkpoint(&initial, true))
    }

    /// Resumes a persisted non-terminal online index build from its exact checkpoint cursor.
    ///
    /// - If already `Active`, returns the `Active` status idempotently (`running: false`).
    /// - If already `Aborted`, refuses with [`rtdb_maintenance::errors::ONLINE_INDEX_ABORTED`].
    /// - If already running on this coordinator, returns its current durable status (`running: true`).
    pub async fn resume_build(
        &self,
        db: Db,
        index_id: IndexId,
        pacing: BackfillPacing,
    ) -> Result<OnlineIndexStatusView> {
        pacing.validate()?;
        let store = self.store_for(db);
        let Some(cp) = store.load_checkpoint(&index_id).await? else {
            return Err(Anomaly::from_code(
                rtdb_maintenance::errors::ONLINE_INDEX_NOT_FOUND,
                format!("No online index build checkpoint exists for {}", index_id),
            ));
        };
        let sm = IndexBuildStateMachine::from_checkpoint(cp.clone())?;
        match sm.phase() {
            IndexBuildPhase::Active { .. } => return Ok(OnlineIndexStatusView::from_checkpoint(&cp, false)),
            IndexBuildPhase::Aborted { reason, .. } => {
                return Err(Anomaly::from_code(
                    rtdb_maintenance::errors::ONLINE_INDEX_ABORTED,
                    format!("Index build {} was previously aborted: {reason}", index_id),
                ));
            }
            _ => {}
        }

        if self.is_running(db, &index_id) {
            return Ok(OnlineIndexStatusView::from_checkpoint(&cp, true));
        }

        let backend = self.require_backend()?;
        let (source, sink) = backend.open(db)?;
        self.launch_worker(db, index_id, cp.table.clone(), pacing, source, sink, store, false)?;
        Ok(OnlineIndexStatusView::from_checkpoint(&cp, true))
    }

    /// Reads the latest durable checkpoint for `(db, index_id)` together with whether a background worker is running.
    pub async fn status(&self, db: Db, index_id: &IndexId) -> Result<OnlineIndexStatusView> {
        let store = self.store_for(db);
        let Some(cp) = store.load_checkpoint(index_id).await? else {
            return Err(Anomaly::from_code(
                rtdb_maintenance::errors::ONLINE_INDEX_NOT_FOUND,
                format!("No online index build checkpoint exists for {}", index_id),
            ));
        };
        let running = self.is_running(db, index_id);
        Ok(OnlineIndexStatusView::from_checkpoint(&cp, running))
    }

    /// Cancels any active background builder for `(db, index_id)`, transitions the durable checkpoint to `Aborted`,
    /// and cleans up staged artefacts via [`OnlineIndexSink::cleanup_staged`].
    pub async fn abort_build(
        &self,
        db: Db,
        index_id: &IndexId,
        reason: String,
    ) -> Result<OnlineIndexStatusView> {
        if reason.trim().is_empty() {
            return Err(Anomaly::from_code(
                INVALID_TRANSITION,
                "Abort reason must not be empty",
            ));
        }
        let backend = self.require_backend()?;
        let (_, sink) = backend.open(db)?;
        let store = self.store_for(db);

        let existing_job = self.jobs.lock().remove(&(db, index_id.clone()));
        if let Some(job) = &existing_job {
            job.cancel.cancel();
            let handle = job.handle.lock().await.take();
            if let Some(handle) = handle {
                let _ = handle.await;
            }
        }

        let builder = OnlineIndexBuilder::new(BackfillPacing::default())?
            .with_clock(Arc::clone(&self.clock));
        let aborted = builder
            .abort_build(index_id, reason, &DynSink(sink), &store)
            .await?;

        if let Some(job) = existing_job {
            let _ = job.state_tx.send(OnlineIndexRunState::Aborted(aborted.clone()));
        }

        Ok(OnlineIndexStatusView::from_checkpoint(&aborted, false))
    }

    /// Awaits completion of a running build or inspects its terminal durable checkpoint if it already settled.
    pub async fn wait_for_build(&self, db: Db, index_id: &IndexId) -> Result<OnlineIndexRunState> {
        let maybe_rx = {
            let guard = self.jobs.lock();
            guard.get(&(db, index_id.clone())).map(|job| job.state_rx.clone())
        };

        if let Some(mut rx) = maybe_rx {
            loop {
                let current = rx.borrow().clone();
                if !matches!(current, OnlineIndexRunState::Running) {
                    return Ok(current);
                }
                if rx.changed().await.is_err() {
                    break;
                }
            }
        }

        let store = self.store_for(db);
        let Some(cp) = store.load_checkpoint(index_id).await? else {
            return Err(Anomaly::from_code(
                rtdb_maintenance::errors::ONLINE_INDEX_NOT_FOUND,
                format!("No online index build checkpoint exists for {}", index_id),
            ));
        };
        match cp.phase {
            IndexBuildPhase::Active { active_since_cut, .. } => Ok(OnlineIndexRunState::Completed(
                OnlineIndexBuildReport {
                    index_id: index_id.clone(),
                    table: cp.table,
                    start_cut: cp.start_cut,
                    active_since_cut,
                    root_digest: None,
                    rows_indexed: cp.rows_indexed,
                    bytes_indexed: cp.bytes_indexed,
                    chunks_completed: cp.chunks_completed,
                    delta_events_applied: cp.delta_events_applied,
                    cutover_retries: 0,
                    qos_throttle_events: 0,
                    resumed_from_checkpoint: false,
                },
            )),
            IndexBuildPhase::Aborted { .. } => Ok(OnlineIndexRunState::Aborted(cp)),
            _ => Ok(OnlineIndexRunState::Cancelled),
        }
    }

    fn is_running(&self, db: Db, index_id: &IndexId) -> bool {
        let guard = self.jobs.lock();
        guard
            .get(&(db, index_id.clone()))
            .is_some_and(|job| matches!(*job.state_rx.borrow(), OnlineIndexRunState::Running))
    }

    fn require_backend(&self) -> Result<Arc<dyn OnlineIndexBackend>> {
        self.backend.read().clone().ok_or_else(|| {
            Anomaly::from_code(
                rtdb_cell_records::errors::NO_NODE,
                "No online index build backend is installed on this control plane",
            )
        })
    }

    fn qos_budget_for(&self, db: Db) -> BackgroundQosBudget {
        let settings = self.qos.read().clone();
        let mut budget = BackgroundQosBudget::background(
            settings.governor,
            DatabaseId::from(db.0),
            settings.chunk_demand,
        );
        budget.backoff_delay = settings.backoff_delay;
        budget.max_backoff_retries = settings.max_backoff_retries;
        budget
    }

    #[allow(clippy::too_many_arguments)]
    fn launch_worker(
        &self,
        db: Db,
        index_id: IndexId,
        table: TableRef,
        pacing: BackfillPacing,
        source: Arc<dyn OnlineIndexSource>,
        sink: Arc<dyn OnlineIndexSink>,
        store: RegisterIndexBuildStore,
        started_fresh: bool,
    ) -> Result<()> {
        let builder = OnlineIndexBuilder::new(pacing)?
            .with_clock(Arc::clone(&self.clock))
            .with_qos(self.qos_budget_for(db));

        let cancel = self.shutdown.child_token();
        let (state_tx, state_rx) = watch::channel(OnlineIndexRunState::Running);
        let job = Arc::new(OnlineIndexJob {
            cancel: cancel.clone(),
            state_tx: state_tx.clone(),
            state_rx,
            handle: AsyncMutex::new(None),
        });

        let key = (db, index_id.clone());
        {
            let mut guard = self.jobs.lock();
            if guard
                .get(&key)
                .is_some_and(|existing| matches!(*existing.state_rx.borrow(), OnlineIndexRunState::Running))
            {
                return Err(Anomaly::from_code(
                    rtdb_cell_records::errors::LIFECYCLE_CONFLICT,
                    format!("Online index build {} is already running", index_id),
                ));
            }
            guard.insert(key.clone(), Arc::clone(&job));
        }

        let jobs = Arc::clone(&self.jobs);
        let job_ref = Arc::clone(&job);
        let handle = tokio::spawn(async move {
            let outcome = builder
                .build_or_resume(
                    index_id,
                    table,
                    &DynSource(source),
                    &DynSink(sink),
                    &store,
                    &cancel,
                )
                .await;

            let next_state = match outcome {
                Ok(mut report) => {
                    if started_fresh {
                        report.resumed_from_checkpoint = false;
                    }
                    OnlineIndexRunState::Completed(report)
                }
                Err(_) if cancel.is_cancelled() => OnlineIndexRunState::Cancelled,
                Err(err) => OnlineIndexRunState::Failed(err),
            };
            let _ = state_tx.send(next_state);

            let mut guard = jobs.lock();
            if guard.get(&key).is_some_and(|current| Arc::ptr_eq(current, &job_ref)) {
                guard.remove(&key);
            }
        });

        // Store JoinHandle so `abort_build` and `shutdown` can await clean worker termination.
        if let Ok(mut slot) = job.handle.try_lock() {
            *slot = Some(handle);
        }

        Ok(())
    }
}

struct DynSource(Arc<dyn OnlineIndexSource>);

#[async_trait]
impl OnlineIndexSource for DynSource {
    async fn current_head(&self) -> Result<Version> {
        self.0.current_head().await
    }

    async fn scan_snapshot_chunk(
        &self,
        table: &TableRef,
        snapshot_cut: Version,
        after_cursor: Option<&[u8]>,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<BackfillChunk> {
        self.0
            .scan_snapshot_chunk(table, snapshot_cut, after_cursor, max_rows, max_bytes)
            .await
    }

    async fn read_delta_batch(
        &self,
        table: &TableRef,
        after_cut: Version,
        up_to_cut: Version,
        max_events: usize,
    ) -> Result<DeltaBatch> {
        self.0
            .read_delta_batch(table, after_cut, up_to_cut, max_events)
            .await
    }
}

struct DynSink(Arc<dyn OnlineIndexSink>);

#[async_trait]
impl OnlineIndexSink for DynSink {
    async fn apply_backfill_chunk(&self, index_id: &IndexId, rows: &[BackfillRow]) -> Result<()> {
        self.0.apply_backfill_chunk(index_id, rows).await
    }

    async fn apply_delta_batch(&self, index_id: &IndexId, events: &[DeltaEvent]) -> Result<()> {
        self.0.apply_delta_batch(index_id, events).await
    }

    async fn compute_staged_root_digest(&self, index_id: &IndexId) -> Result<Digest> {
        self.0.compute_staged_root_digest(index_id).await
    }

    async fn try_atomic_cutover(
        &self,
        index_id: &IndexId,
        table: &TableRef,
        cutover_cut: Version,
        root_digest: Digest,
    ) -> Result<CutoverAttempt> {
        self.0
            .try_atomic_cutover(index_id, table, cutover_cut, root_digest)
            .await
    }

    async fn cleanup_staged(&self, index_id: &IndexId) -> Result<()> {
        self.0.cleanup_staged(index_id).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    use rtdb_budget::qos::TenantQos;
    use rtdb_cell_records::{
        name::DatabaseName,
        records::{ControlRecords, NameRecord, RouteClaim},
    };
    use rtdb_domain::names::CellName;
    use rtdb_effects::{WallClock, WallTime};
    use rtdb_maintenance::online_index::{DeltaMutationKind, VersionedIndexTable};
    use rtdb_store::register::Pool;
    use tokio::sync::Notify;

    use super::*;
    use crate::admin::{Reply, Request, online_index_pacing};

    #[derive(Clone)]
    struct StoredRow {
        index_key: Vec<u8>,
        payload: Vec<u8>,
        version: Version,
    }

    struct LiveDatabaseState {
        head: Version,
        next_ordinal: u64,
        /// Full snapshot history at each committed version so `scan_snapshot_chunk` reads the exact immutable cut.
        snapshots: BTreeMap<Version, BTreeMap<Vec<u8>, StoredRow>>,
        /// Current live rows at `head`.
        current: BTreeMap<Vec<u8>, StoredRow>,
        /// Append-only delta log ordered by `(version, ordinal)`.
        deltas: Vec<DeltaEvent>,
        /// Staged / active index tables keyed by `IndexId`.
        indexes: BTreeMap<IndexId, VersionedIndexTable>,
        /// Recorded snapshot scan cursors for verifying exact checkpoint resume (zero re-scan).
        scan_cursors: Vec<Option<Vec<u8>>>,
        /// Cleaned-up index ids recorded on abort.
        cleaned_up: Vec<IndexId>,
        /// Optional one-shot foreground write injected during the first cutover attempt to prove zero-pause retry.
        inject_cutover_write: Option<(Vec<u8>, Vec<u8>, Vec<u8>)>,
    }

    struct LiveTestBackend {
        db: Db,
        state: Arc<Mutex<LiveDatabaseState>>,
        chunk_delay: Duration,
        chunk_applied: Arc<Notify>,
        chunks_scanned: Arc<AtomicU64>,
        pause_after_chunks: Arc<AtomicU64>,
        resume_gate: Arc<Notify>,
        paused: Arc<AtomicBool>,
        interrupt_on_resume: Arc<AtomicBool>,
    }

    impl LiveTestBackend {
        fn new(db: Db, chunk_delay: Duration) -> Arc<Self> {
            let mut snapshots = BTreeMap::new();
            snapshots.insert(Version(0), BTreeMap::new());
            Arc::new(Self {
                db,
                state: Arc::new(Mutex::new(LiveDatabaseState {
                    head: Version(0),
                    next_ordinal: 1,
                    snapshots,
                    current: BTreeMap::new(),
                    deltas: Vec::new(),
                    indexes: BTreeMap::new(),
                    scan_cursors: Vec::new(),
                    cleaned_up: Vec::new(),
                    inject_cutover_write: None,
                })),
                chunk_delay,
                chunk_applied: Arc::new(Notify::new()),
                chunks_scanned: Arc::new(AtomicU64::new(0)),
                pause_after_chunks: Arc::new(AtomicU64::new(u64::MAX)),
                resume_gate: Arc::new(Notify::new()),
                paused: Arc::new(AtomicBool::new(false)),
                interrupt_on_resume: Arc::new(AtomicBool::new(false)),
            })
        }

        fn put(&self, pk: &[u8], index_key: &[u8], payload: &[u8]) -> Version {
            let mut st = self.state.lock();
            let ver = Version(st.head.0 + 1);
            let ord = st.next_ordinal;
            st.next_ordinal += 1;
            st.head = ver;
            let existed = st.current.contains_key(pk);
            st.current.insert(
                pk.to_vec(),
                StoredRow {
                    index_key: index_key.to_vec(),
                    payload: payload.to_vec(),
                    version: ver,
                },
            );
            let snapshot = st.current.clone();
            st.snapshots.insert(ver, snapshot);
            let kind = if existed {
                DeltaMutationKind::Update {
                    index_key: index_key.to_vec(),
                    payload: payload.to_vec(),
                }
            } else {
                DeltaMutationKind::Put {
                    index_key: index_key.to_vec(),
                    payload: payload.to_vec(),
                }
            };
            st.deltas.push(DeltaEvent {
                version: ver,
                ordinal: ord,
                primary_key: pk.to_vec(),
                kind,
            });
            ver
        }

        fn delete(&self, pk: &[u8], erase: bool) -> Version {
            let mut st = self.state.lock();
            let ver = Version(st.head.0 + 1);
            let ord = st.next_ordinal;
            st.next_ordinal += 1;
            st.head = ver;
            st.current.remove(pk);
            let snapshot = st.current.clone();
            st.snapshots.insert(ver, snapshot);
            st.deltas.push(DeltaEvent {
                version: ver,
                ordinal: ord,
                primary_key: pk.to_vec(),
                kind: if erase { DeltaMutationKind::Erase } else { DeltaMutationKind::Delete },
            });
            ver
        }

        fn expected_entries_at(&self, cut: Version) -> BTreeMap<(Vec<u8>, Vec<u8>), Vec<u8>> {
            let st = self.state.lock();
            let snap = st.snapshots.get(&cut).expect("snapshot exists at cut");
            let mut out = BTreeMap::new();
            for (pk, row) in snap {
                out.insert((row.index_key.clone(), pk.clone()), row.payload.clone());
            }
            out
        }

        fn index_table(&self, index_id: &IndexId) -> Option<VersionedIndexTable> {
            self.state.lock().indexes.get(index_id).cloned()
        }
    }

    impl OnlineIndexBackend for LiveTestBackend {
        fn open(&self, db: Db) -> Result<(Arc<dyn OnlineIndexSource>, Arc<dyn OnlineIndexSink>)> {
            assert_eq!(db, self.db);
            let handle = Arc::new(LiveTestHandle {
                state: Arc::clone(&self.state),
                chunk_delay: self.chunk_delay,
                chunk_applied: Arc::clone(&self.chunk_applied),
                chunks_scanned: Arc::clone(&self.chunks_scanned),
                pause_after_chunks: Arc::clone(&self.pause_after_chunks),
                resume_gate: Arc::clone(&self.resume_gate),
                paused: Arc::clone(&self.paused),
                interrupt_on_resume: Arc::clone(&self.interrupt_on_resume),
            });
            Ok((handle.clone(), handle))
        }
    }

    struct LiveTestHandle {
        state: Arc<Mutex<LiveDatabaseState>>,
        chunk_delay: Duration,
        chunk_applied: Arc<Notify>,
        chunks_scanned: Arc<AtomicU64>,
        pause_after_chunks: Arc<AtomicU64>,
        resume_gate: Arc<Notify>,
        paused: Arc<AtomicBool>,
        interrupt_on_resume: Arc<AtomicBool>,
    }

    #[async_trait]
    impl OnlineIndexSource for LiveTestHandle {
        async fn current_head(&self) -> Result<Version> {
            Ok(self.state.lock().head)
        }

        async fn scan_snapshot_chunk(
            &self,
            _table: &TableRef,
            snapshot_cut: Version,
            after_cursor: Option<&[u8]>,
            max_rows: usize,
            max_bytes: usize,
        ) -> Result<BackfillChunk> {
            if !self.chunk_delay.is_zero() {
                tokio::time::sleep(self.chunk_delay).await;
            }
            let pause_at = self.pause_after_chunks.load(Ordering::SeqCst);
            if self.chunks_scanned.load(Ordering::SeqCst) >= pause_at {
                self.paused.store(true, Ordering::SeqCst);
                self.chunk_applied.notify_waiters();
                self.resume_gate.notified().await;
                if self.interrupt_on_resume.swap(false, Ordering::SeqCst) {
                    return Err(Anomaly::from_code(
                        rtdb_value::error::Kind::Interrupted(rtdb_value::error::InterruptedKind::Cancelled).code(),
                        "simulated mid-backfill process restart",
                    ));
                }
            }

            let mut st = self.state.lock();
            st.scan_cursors.push(after_cursor.map(ToOwned::to_owned));
            let snap = st.snapshots.get(&snapshot_cut).cloned().unwrap_or_default();
            drop(st);

            let mut rows = Vec::new();
            let mut used_bytes = 0usize;
            let mut remaining_after = false;

            for (pk, row) in snap {
                if let Some(cursor) = after_cursor
                    && pk.as_slice() <= cursor
                {
                    continue;
                }
                let candidate = BackfillRow {
                    primary_key: pk,
                    index_key: row.index_key,
                    payload: row.payload,
                    version: row.version,
                };
                let sz = candidate.encoded_byte_size();
                if !rows.is_empty() && (rows.len() >= max_rows || used_bytes.saturating_add(sz) > max_bytes) {
                    remaining_after = true;
                    break;
                }
                used_bytes = used_bytes.saturating_add(sz);
                rows.push(candidate);
            }

            Ok(BackfillChunk { rows, exhausted: !remaining_after })
        }

        async fn read_delta_batch(
            &self,
            _table: &TableRef,
            after_cut: Version,
            up_to_cut: Version,
            max_events: usize,
        ) -> Result<DeltaBatch> {
            let st = self.state.lock();
            let matching: Vec<DeltaEvent> = st
                .deltas
                .iter()
                .filter(|ev| ev.version > after_cut && ev.version <= up_to_cut)
                .cloned()
                .collect();
            if matching.is_empty() {
                return Ok(DeltaBatch { events: Vec::new(), through: up_to_cut });
            }
            if matching.len() <= max_events {
                return Ok(DeltaBatch { events: matching, through: up_to_cut });
            }
            let slice = matching[..max_events].to_vec();
            let through = slice.last().map_or(up_to_cut, |ev| ev.version);
            Ok(DeltaBatch { events: slice, through })
        }
    }

    #[async_trait]
    impl OnlineIndexSink for LiveTestHandle {
        async fn apply_backfill_chunk(&self, index_id: &IndexId, rows: &[BackfillRow]) -> Result<()> {
            let mut st = self.state.lock();
            let table = st.indexes.entry(index_id.clone()).or_default();
            for row in rows {
                table.apply_backfill_row(row);
            }
            drop(st);
            self.chunks_scanned.fetch_add(1, Ordering::SeqCst);
            self.chunk_applied.notify_waiters();
            Ok(())
        }

        async fn apply_delta_batch(&self, index_id: &IndexId, events: &[DeltaEvent]) -> Result<()> {
            let mut st = self.state.lock();
            let table = st.indexes.entry(index_id.clone()).or_default();
            for ev in events {
                table.apply_delta_event(ev);
            }
            Ok(())
        }

        async fn compute_staged_root_digest(&self, index_id: &IndexId) -> Result<Digest> {
            let st = self.state.lock();
            let digest = st
                .indexes
                .get(index_id)
                .map_or_else(|| VersionedIndexTable::new().root_digest(), VersionedIndexTable::root_digest);
            Ok(digest)
        }

        async fn try_atomic_cutover(
            &self,
            index_id: &IndexId,
            _table: &TableRef,
            cutover_cut: Version,
            root_digest: Digest,
        ) -> Result<CutoverAttempt> {
            let mut st = self.state.lock();
            // Simulate a concurrent foreground write racing right at cutover without pausing writers.
            if let Some((pk, idx_key, payload)) = st.inject_cutover_write.take() {
                let ver = Version(st.head.0 + 1);
                let ord = st.next_ordinal;
                st.next_ordinal += 1;
                st.head = ver;
                st.current.insert(
                    pk.clone(),
                    StoredRow { index_key: idx_key.clone(), payload: payload.clone(), version: ver },
                );
                let snapshot = st.current.clone();
                st.snapshots.insert(ver, snapshot);
                st.deltas.push(DeltaEvent {
                    version: ver,
                    ordinal: ord,
                    primary_key: pk,
                    kind: DeltaMutationKind::Put { index_key: idx_key, payload },
                });
                return Ok(CutoverAttempt::HeadAdvanced(ver));
            }

            if st.head > cutover_cut {
                return Ok(CutoverAttempt::HeadAdvanced(st.head));
            }
            let table = st.indexes.entry(index_id.clone()).or_default();
            assert_eq!(table.root_digest(), root_digest, "staged digest must match at atomic cutover");
            table.activate_at(cutover_cut);
            Ok(CutoverAttempt::Committed)
        }

        async fn cleanup_staged(&self, index_id: &IndexId) -> Result<()> {
            let mut st = self.state.lock();
            st.indexes.remove(index_id);
            st.cleaned_up.push(index_id.clone());
            Ok(())
        }
    }

    /// Drives the exact operator authorization + route resolution + online index execution path that
    /// [`crate::control::ControlPlane::handle_admin`] executes.
    async fn dispatch_admin_online_index(
        cell: &Cell,
        records: &ControlRecords,
        coordinator: &OnlineIndexCoordinator,
        wall: &dyn WallClock,
        actor: rtdb_trust::operator::OperatorActor,
        request: Request,
    ) -> Result<Reply> {
        let cell_name = CellName::try_from(cell.as_str().to_owned())?;
        let operation = crate::control::administration::operation(&request);
        let permit = records
            .claim_with_terminal_revocations(cell, |current| {
                rtdb_trust::operator::authorize(&cell_name, actor, operation, current, wall.now())
            })
            .await?;

        let answer = match request {
            Request::CreateOnlineIndex {
                name,
                index_id,
                table,
                max_rows_per_chunk,
                max_bytes_per_chunk,
                min_inter_chunk_delay_millis,
                checkpoint_every_chunks,
            } => {
                DatabaseName::parse(&name)?;
                let index_id = IndexId::try_new(index_id)?;
                let table = TableRef::parse(&table)?;
                let pacing = online_index_pacing(
                    max_rows_per_chunk,
                    max_bytes_per_chunk,
                    min_inter_chunk_delay_millis,
                    checkpoint_every_chunks,
                )?;
                let Some(route) = records.read_named_route(cell, &name).await? else {
                    return Ok(Reply::Gone);
                };
                let Some(NameRecord::Bound { db, .. }) = records.name(&route.value.pool, &name).await?.map(|r| r.value) else {
                    return Ok(Reply::Gone);
                };
                records
                    .claim_with_terminal_revocations(cell, |current| permit.advance(current, wall.now()))
                    .await?;
                let status = coordinator.start_build(db, index_id, table, pacing).await?;
                Ok(Reply::OnlineIndex { name, status })
            }
            Request::OnlineIndexStatus { name, index_id } => {
                DatabaseName::parse(&name)?;
                let index_id = IndexId::try_new(index_id)?;
                let Some(route) = records.read_named_route(cell, &name).await? else {
                    return Ok(Reply::Gone);
                };
                let Some(NameRecord::Bound { db, .. }) = records.name(&route.value.pool, &name).await?.map(|r| r.value) else {
                    return Ok(Reply::Gone);
                };
                let status = coordinator.status(db, &index_id).await?;
                Ok(Reply::OnlineIndex { name, status })
            }
            Request::ResumeOnlineIndex {
                name,
                index_id,
                max_rows_per_chunk,
                max_bytes_per_chunk,
                min_inter_chunk_delay_millis,
                checkpoint_every_chunks,
            } => {
                DatabaseName::parse(&name)?;
                let index_id = IndexId::try_new(index_id)?;
                let pacing = online_index_pacing(
                    max_rows_per_chunk,
                    max_bytes_per_chunk,
                    min_inter_chunk_delay_millis,
                    checkpoint_every_chunks,
                )?;
                let Some(route) = records.read_named_route(cell, &name).await? else {
                    return Ok(Reply::Gone);
                };
                let Some(NameRecord::Bound { db, .. }) = records.name(&route.value.pool, &name).await?.map(|r| r.value) else {
                    return Ok(Reply::Gone);
                };
                records
                    .claim_with_terminal_revocations(cell, |current| permit.advance(current, wall.now()))
                    .await?;
                let status = coordinator.resume_build(db, index_id, pacing).await?;
                Ok(Reply::OnlineIndex { name, status })
            }
            Request::AbortOnlineIndex { name, index_id, reason } => {
                DatabaseName::parse(&name)?;
                let index_id = IndexId::try_new(index_id)?;
                let Some(route) = records.read_named_route(cell, &name).await? else {
                    return Ok(Reply::Gone);
                };
                let Some(NameRecord::Bound { db, .. }) = records.name(&route.value.pool, &name).await?.map(|r| r.value) else {
                    return Ok(Reply::Gone);
                };
                records
                    .claim_with_terminal_revocations(cell, |current| permit.advance(current, wall.now()))
                    .await?;
                let status = coordinator.abort_build(db, &index_id, reason).await?;
                Ok(Reply::OnlineIndex { name, status })
            }
            _ => unreachable!("test helper handles online index requests"),
        };

        records
            .claim_with_terminal_revocations(cell, |current| permit.advance(current, wall.now()))
            .await?;
        answer
    }

    async fn setup_bound_database(registers: &RegisterStore, cell: &Cell, pool: &Pool, name: &str, db: Db) -> ControlRecords {
        let records = ControlRecords::on(registers.clone());
        records.bind_name(cell, pool, name, db, RouteClaim::Claim).await.unwrap();
        records
    }

    fn operator_actor(cell: &Cell, wall: &dyn WallClock) -> rtdb_trust::operator::OperatorActor {
        let cell_name = CellName::try_from(cell.as_str().to_owned()).unwrap();
        let not_after = WallTime::from_micros(wall.now().as_micros() + 300_000_000);
        rtdb_trust::operator::OperatorActor::fixture(cell_name, "ops-1".to_owned(), [0x42; 32], not_after)
    }

    #[tokio::test]
    async fn online_index_end_to_end_concurrent_writes_mid_backfill_restart_and_atomic_cutover() {
        let registers = RegisterStore::in_memory();
        let cell = Cell::new("cell-online-idx");
        let pool = Pool::new("pool-a");
        let db = Db(uuid::Uuid::from_u128(0x0102_0304_0506_0708));
        let records = setup_bound_database(&registers, &cell, &pool, "orders", db).await;
        let wall = rtdb_effects::system::wall();
        let clock = rtdb_effects::system::monotonic();

        // Shared DRF QoS governor shared between foreground traffic and background online index backfill.
        let qos = SharedQosGovernor::new(ResourceCapacities {
            memory_bytes: 64 << 20,
            cpu_work_units: 1_000,
            log_append_bytes_per_sec: 64 << 20,
            active_requests: 64,
        });
        let fg_tenant = DatabaseId::from_log_number(999);
        qos.register(fg_tenant, TenantQos { weight: 16, min_share: 0.5, max_burst: 1.0 });

        let backend = LiveTestBackend::new(db, Duration::from_millis(2));
        // Seed 40 base rows before starting the online index build.
        for i in 0..40u32 {
            let pk = format!("pk-{i:04}");
            let idx = format!("sku-{:02}", i % 8);
            let payload = format!("base-{i}");
            backend.put(pk.as_bytes(), idx.as_bytes(), payload.as_bytes());
        }
        let expected_start_cut = backend.state.lock().head;
        // Inject one foreground write racing right at the first cutover attempt so we also prove zero-pause HeadAdvanced retry.
        backend.state.lock().inject_cutover_write = Some((
            b"pk-9000".to_vec(),
            b"sku-race".to_vec(),
            b"cutover-race-write".to_vec(),
        ));
        // Pause backfill after 3 chunks so we deterministically observe mid-backfill checkpoint and simulate restart.
        backend.pause_after_chunks.store(3, Ordering::SeqCst);

        // --- Coordinator incarnation #1 ---
        let coord1 = OnlineIndexCoordinator::new(cell.clone(), registers.clone(), Arc::clone(&clock));
        coord1.install_backend(backend.clone());
        coord1.configure_qos(
            Arc::clone(&qos),
            ResourceDemand { memory_bytes: 1 << 20, cpu_work_units: 40, log_append_bytes_per_sec: 0, active_requests: 1 },
            Duration::from_millis(2),
            128,
        );

        let create_req = Request::CreateOnlineIndex {
            name: "orders".into(),
            index_id: "idx_orders_sku".into(),
            table: "public.orders".into(),
            max_rows_per_chunk: Some(5),
            max_bytes_per_chunk: None,
            min_inter_chunk_delay_millis: Some(1),
            checkpoint_every_chunks: Some(1),
        };
        let reply = dispatch_admin_online_index(
            &cell, &records, &coord1, wall.as_ref(), operator_actor(&cell, wall.as_ref()), create_req,
        )
        .await
        .unwrap();
        let Reply::OnlineIndex { name, status } = reply else { panic!("expected OnlineIndex reply") };
        assert_eq!(name, "orders");
        assert_eq!(status.phase, "Planned");
        assert_eq!(status.start_cut, expected_start_cut.0);
        assert!(status.running);

        // Concurrently execute foreground writes under foreground QoS leases while backfill runs!
        let backend_fg = Arc::clone(&backend);
        let qos_fg = Arc::clone(&qos);
        let fg_phase1 = tokio::spawn(async move {
            for step in 0..12u32 {
                let _lease = qos_fg
                    .admit_lease(
                        fg_tenant,
                        ResourceDemand {
                            memory_bytes: 4 << 20,
                            cpu_work_units: 200,
                            log_append_bytes_per_sec: 0,
                            active_requests: 1,
                        },
                    )
                    .expect("foreground traffic must never be starved by background index build");
                match step % 4 {
                    0 => {
                        // Concurrent new insert
                        backend_fg.put(
                            format!("pk-live-{step:02}").as_bytes(),
                            b"sku-live",
                            format!("live-val-{step}").as_bytes(),
                        );
                    }
                    1 => {
                        // Concurrent update to an already-backfilled row (pk-0001..pk-0009)
                        backend_fg.put(
                            format!("pk-{:04}", step).as_bytes(),
                            b"sku-updated",
                            format!("updated-val-{step}").as_bytes(),
                        );
                    }
                    2 => {
                        // Concurrent delete of a base row not yet scanned or already scanned
                        backend_fg.delete(format!("pk-{:04}", 20 + step).as_bytes(), false);
                    }
                    _ => {
                        // Concurrent erase of an early base row
                        backend_fg.delete(format!("pk-{:04}", step).as_bytes(), true);
                    }
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        });

        // Wait until at least 3 chunks are checkpointed and the builder hits the pause point mid-backfill.
        while !backend.paused.load(Ordering::SeqCst) {
            backend.chunk_applied.notified().await;
        }
        fg_phase1.await.unwrap();

        // Index must NOT be visible before atomic cutover.
        let head_mid = backend.state.lock().head;
        let mid_table = backend.index_table(&IndexId::new("idx_orders_sku")).unwrap();
        assert!(!mid_table.is_visible_at(head_mid), "staged index must stay invisible mid-backfill");
        assert!(mid_table.lookup_at(head_mid, b"sku-00").is_none());

        // Inspect status before crash/restart.
        let status_mid = dispatch_admin_online_index(
            &cell,
            &records,
            &coord1,
            wall.as_ref(),
            operator_actor(&cell, wall.as_ref()),
            Request::OnlineIndexStatus { name: "orders".into(), index_id: "idx_orders_sku".into() },
        )
        .await
        .unwrap();
        let Reply::OnlineIndex { status: pre_crash_status, .. } = status_mid else {
            panic!("expected OnlineIndex status");
        };
        assert_eq!(pre_crash_status.phase, "Backfilling");
        assert!(pre_crash_status.has_cursor);
        assert_eq!(pre_crash_status.chunks_completed, 3);
        assert_eq!(pre_crash_status.rows_indexed, 15);

        // Simulate abrupt mid-backfill ControlPlane restart: cancel coordinator #1, interrupt the paused scan, and drop it!
        coord1.cancel_all();
        backend.pause_after_chunks.store(u64::MAX, Ordering::SeqCst);
        backend.interrupt_on_resume.store(true, Ordering::SeqCst);
        backend.resume_gate.notify_waiters();
        coord1.shutdown().await;
        drop(coord1);

        // Record the exact persisted cursor before restart and commit more foreground writes while builder is down!
        let persisted_before_restart = RegisterIndexBuildStore::new(registers.clone(), cell.clone(), db)
            .load_checkpoint(&IndexId::new("idx_orders_sku"))
            .await
            .unwrap()
            .expect("checkpoint persisted across restart");
        let saved_cursor = persisted_before_restart
            .phase
            .cursor()
            .expect("Backfilling checkpoint retains cursor")
            .to_vec();
        assert_eq!(saved_cursor, b"pk-0014");

        // Foreground writes during ControlPlane downtime (must never pause and must be caught up after resume!).
        backend.put(b"pk-downtime-01", b"sku-down", b"while-restarting-1");
        backend.put(b"pk-0035", b"sku-updated-late", b"overwrote-unscanned-base");
        backend.delete(b"pk-0038", false);
        backend.delete(b"pk-0002", true);

        let scans_before_resume = backend.state.lock().scan_cursors.len();

        // --- Coordinator incarnation #2 (brand-new coordinator over the SAME RegisterStore!) ---
        let coord2 = OnlineIndexCoordinator::new(cell.clone(), registers.clone(), Arc::clone(&clock));
        coord2.install_backend(backend.clone());
        coord2.configure_qos(
            Arc::clone(&qos),
            ResourceDemand { memory_bytes: 1 << 20, cpu_work_units: 40, log_append_bytes_per_sec: 0, active_requests: 1 },
            Duration::from_millis(2),
            128,
        );

        // OnlineIndexStatus immediately observes the durable Backfilling checkpoint with running=false!
        let status_after_restart = dispatch_admin_online_index(
            &cell,
            &records,
            &coord2,
            wall.as_ref(),
            operator_actor(&cell, wall.as_ref()),
            Request::OnlineIndexStatus { name: "orders".into(), index_id: "idx_orders_sku".into() },
        )
        .await
        .unwrap();
        let Reply::OnlineIndex { status: post_restart_status, .. } = status_after_restart else {
            panic!("expected OnlineIndex status");
        };
        assert_eq!(post_restart_status.phase, "Backfilling");
        assert!(post_restart_status.has_cursor);
        assert!(!post_restart_status.running);
        assert_eq!(post_restart_status.chunks_completed, 3);
        assert_eq!(post_restart_status.rows_indexed, 15);

        // Resume via admin API!
        let resume_reply = dispatch_admin_online_index(
            &cell,
            &records,
            &coord2,
            wall.as_ref(),
            operator_actor(&cell, wall.as_ref()),
            Request::ResumeOnlineIndex {
                name: "orders".into(),
                index_id: "idx_orders_sku".into(),
                max_rows_per_chunk: Some(5),
                max_bytes_per_chunk: None,
                min_inter_chunk_delay_millis: Some(1),
                checkpoint_every_chunks: Some(1),
            },
        )
        .await
        .unwrap();
        let Reply::OnlineIndex { status: resumed_status, .. } = resume_reply else {
            panic!("expected OnlineIndex reply");
        };
        assert!(resumed_status.running);

        // Concurrent foreground writes during resumed backfill + catch-up!
        for extra in 0..6u32 {
            let _lease = qos
                .admit_lease(
                    fg_tenant,
                    ResourceDemand {
                        memory_bytes: 4 << 20,
                        cpu_work_units: 150,
                        log_append_bytes_per_sec: 0,
                        active_requests: 1,
                    },
                )
                .expect("foreground lease admitted during resumed catch-up");
            backend.put(
                format!("pk-post-resume-{extra:02}").as_bytes(),
                b"sku-post",
                format!("post-val-{extra}").as_bytes(),
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }

        // Wait for build completion!
        let run_state = coord2
            .wait_for_build(db, &IndexId::new("idx_orders_sku"))
            .await
            .unwrap();
        let OnlineIndexRunState::Completed(report) = run_state else {
            panic!("expected Completed report, got {run_state:?}");
        };
        assert!(report.resumed_from_checkpoint, "must report resumed_from_checkpoint=true after restart");
        assert!(report.cutover_retries >= 1, "expected at least one zero-pause HeadAdvanced cutover retry");
        assert_eq!(report.rows_indexed, 40, "all 40 base rows indexed across crash+resume without double-counting");
        assert!(report.delta_events_applied > 0);

        // Verify resumed scans started strictly at `saved_cursor` (never re-scanned keys <= pk-0014!).
        let cursors_after_resume: Vec<Option<Vec<u8>>> = backend.state.lock().scan_cursors[scans_before_resume..].to_vec();
        assert!(!cursors_after_resume.is_empty());
        assert_eq!(
            cursors_after_resume[0].as_deref(),
            Some(saved_cursor.as_slice()),
            "first scan after restart must begin from exact persisted cursor"
        );
        for c in &cursors_after_resume {
            assert!(
                c.as_deref().is_some_and(|k| k >= saved_cursor.as_slice()),
                "resumed scan must never regress behind persisted cursor: {c:?}"
            );
        }

        // Verify durable status is now Active at one exact cut!
        let final_status_reply = dispatch_admin_online_index(
            &cell,
            &records,
            &coord2,
            wall.as_ref(),
            operator_actor(&cell, wall.as_ref()),
            Request::OnlineIndexStatus { name: "orders".into(), index_id: "idx_orders_sku".into() },
        )
        .await
        .unwrap();
        let Reply::OnlineIndex { status: final_status, .. } = final_status_reply else {
            panic!("expected OnlineIndex status");
        };
        assert_eq!(final_status.phase, "Active");
        assert!(!final_status.running);
        let active_cut = Version(final_status.active_since_cut.expect("active_since_cut recorded"));
        assert_eq!(active_cut, report.active_since_cut);

        // Verify atomic single-cut activation: invisible at cut - 1, 100% exact ground-truth entries at cut!
        let active_table = backend.index_table(&IndexId::new("idx_orders_sku")).unwrap();
        assert!(!active_table.is_visible_at(Version(active_cut.0 - 1)));
        assert!(active_table.lookup_at(Version(active_cut.0 - 1), b"sku-00").is_none());
        assert!(active_table.is_visible_at(active_cut));

        let expected_entries = backend.expected_entries_at(active_cut);
        let visible_entries = active_table
            .visible_entries_at(active_cut)
            .expect("index visible at active_since_cut");
        assert_eq!(
            visible_entries, expected_entries,
            "activated index must match ground-truth database state at active_since_cut with zero lost writes or resurrected deletes"
        );
        // Spot-check the cutover-race write, downtime write, updated base row, and erased/deleted rows!
        assert_eq!(
            active_table.lookup_at(active_cut, b"sku-race").unwrap(),
            vec![(b"pk-9000".to_vec(), b"cutover-race-write".to_vec())]
        );
        assert_eq!(
            active_table.lookup_at(active_cut, b"sku-down").unwrap(),
            vec![(b"pk-downtime-01".to_vec(), b"while-restarting-1".to_vec())]
        );
        assert_eq!(
            active_table.lookup_at(active_cut, b"sku-updated-late").unwrap(),
            vec![(b"pk-0035".to_vec(), b"overwrote-unscanned-base".to_vec())]
        );
        assert!(!visible_entries.keys().any(|(_, pk)| pk == b"pk-0038" || pk == b"pk-0002"));

        coord2.shutdown().await;
    }

    #[tokio::test]
    async fn online_index_abort_cancels_in_flight_build_cleans_staged_and_refuses_resume() {
        let registers = RegisterStore::in_memory();
        let cell = Cell::new("cell-abort");
        let pool = Pool::new("pool-a");
        let db = Db(uuid::Uuid::from_u128(0xABCD_0001));
        let records = setup_bound_database(&registers, &cell, &pool, "ledger", db).await;
        let wall = rtdb_effects::system::wall();
        let clock = rtdb_effects::system::monotonic();

        let backend = LiveTestBackend::new(db, Duration::from_millis(2));
        for i in 0..20u32 {
            backend.put(format!("k-{i:03}").as_bytes(), b"idx", b"val");
        }
        backend.pause_after_chunks.store(1, Ordering::SeqCst);

        let coord = OnlineIndexCoordinator::new(cell.clone(), registers.clone(), clock);
        coord.install_backend(backend.clone());

        dispatch_admin_online_index(
            &cell,
            &records,
            &coord,
            wall.as_ref(),
            operator_actor(&cell, wall.as_ref()),
            Request::CreateOnlineIndex {
                name: "ledger".into(),
                index_id: "idx_abort_me".into(),
                table: "ledger".into(),
                max_rows_per_chunk: Some(4),
                max_bytes_per_chunk: None,
                min_inter_chunk_delay_millis: Some(1),
                checkpoint_every_chunks: Some(1),
            },
        )
        .await
        .unwrap();

        while !backend.paused.load(Ordering::SeqCst) {
            backend.chunk_applied.notified().await;
        }
        // Release pause gate so the cancelled worker exits cleanly when abort cancels it.
        backend.pause_after_chunks.store(u64::MAX, Ordering::SeqCst);
        backend.interrupt_on_resume.store(true, Ordering::SeqCst);
        let resume_gate = Arc::clone(&backend.resume_gate);
        let unblocker = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            resume_gate.notify_waiters();
        });

        let abort_reply = dispatch_admin_online_index(
            &cell,
            &records,
            &coord,
            wall.as_ref(),
            operator_actor(&cell, wall.as_ref()),
            Request::AbortOnlineIndex {
                name: "ledger".into(),
                index_id: "idx_abort_me".into(),
                reason: "operator halted backfill".into(),
            },
        )
        .await
        .unwrap();
        unblocker.await.unwrap();

        let Reply::OnlineIndex { status, .. } = abort_reply else { panic!("expected OnlineIndex reply") };
        assert_eq!(status.phase, "Aborted");
        assert!(!status.running);
        assert_eq!(status.abort_reason.as_deref(), Some("operator halted backfill"));
        assert!(backend.index_table(&IndexId::new("idx_abort_me")).is_none());
        assert!(backend.state.lock().cleaned_up.contains(&IndexId::new("idx_abort_me")));

        // Subsequent resume must be refused with ONLINE_INDEX_ABORTED.
        let resume_err = dispatch_admin_online_index(
            &cell,
            &records,
            &coord,
            wall.as_ref(),
            operator_actor(&cell, wall.as_ref()),
            Request::ResumeOnlineIndex {
                name: "ledger".into(),
                index_id: "idx_abort_me".into(),
                max_rows_per_chunk: None,
                max_bytes_per_chunk: None,
                min_inter_chunk_delay_millis: None,
                checkpoint_every_chunks: None,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(resume_err.code, rtdb_maintenance::errors::ONLINE_INDEX_ABORTED);
    }

    #[tokio::test]
    async fn online_index_duplicate_create_and_unknown_status_refuse_with_typed_codes() {
        let registers = RegisterStore::in_memory();
        let cell = Cell::new("cell-conflicts");
        let pool = Pool::new("pool-a");
        let db = Db(uuid::Uuid::from_u128(0xABCD_0002));
        let records = setup_bound_database(&registers, &cell, &pool, "orders", db).await;
        let wall = rtdb_effects::system::wall();
        let clock = rtdb_effects::system::monotonic();

        let backend = LiveTestBackend::new(db, Duration::ZERO);
        backend.put(b"k1", b"i1", b"v1");

        let coord = OnlineIndexCoordinator::new(cell.clone(), registers.clone(), clock);
        coord.install_backend(backend);

        let missing = dispatch_admin_online_index(
            &cell,
            &records,
            &coord,
            wall.as_ref(),
            operator_actor(&cell, wall.as_ref()),
            Request::OnlineIndexStatus { name: "orders".into(), index_id: "missing".into() },
        )
        .await
        .unwrap_err();
        assert_eq!(missing.code, rtdb_maintenance::errors::ONLINE_INDEX_NOT_FOUND);

        dispatch_admin_online_index(
            &cell,
            &records,
            &coord,
            wall.as_ref(),
            operator_actor(&cell, wall.as_ref()),
            Request::CreateOnlineIndex {
                name: "orders".into(),
                index_id: "idx_dup".into(),
                table: "orders".into(),
                max_rows_per_chunk: None,
                max_bytes_per_chunk: None,
                min_inter_chunk_delay_millis: Some(0),
                checkpoint_every_chunks: Some(1),
            },
        )
        .await
        .unwrap();

        let dup = dispatch_admin_online_index(
            &cell,
            &records,
            &coord,
            wall.as_ref(),
            operator_actor(&cell, wall.as_ref()),
            Request::CreateOnlineIndex {
                name: "orders".into(),
                index_id: "idx_dup".into(),
                table: "orders".into(),
                max_rows_per_chunk: None,
                max_bytes_per_chunk: None,
                min_inter_chunk_delay_millis: None,
                checkpoint_every_chunks: None,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(dup.code, rtdb_cell_records::errors::LIFECYCLE_CONFLICT);

        let state = coord.wait_for_build(db, &IndexId::new("idx_dup")).await.unwrap();
        assert!(matches!(state, OnlineIndexRunState::Completed(_)));
    }
}
