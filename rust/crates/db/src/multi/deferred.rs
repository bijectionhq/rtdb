//! Deferred checkpoints: capture under the database lock, build without it,
//! announce under it again.
//!
//! A deferred checkpoint describes the cut `through`, the head when the writer
//! captured it. Commits continue while the manifest is built and uploaded, so
//! the announcing record lands later. Installation selects the checkpoint
//! and trims through its cut. Replay uses the checkpoint at floor `through + 1`
//! and applies every retained record after it, so the commits between the cut
//! and the announcement are kept.

use std::sync::Arc;

use rtdb_crypt::Generation;
use rtdb_format::journal::{Checkpoint, Hold, Manifest, ObjectId, OrderedStoreHold, SqlCheckpointFiles};
use rtdb_storage::{IoClass, IoRegion};
use rtdb_store::{ObjectStore, ReservedFile, ReservedManifest};
use rtdb_tx::transact::TransactState;
use rtdb_types::{Anomaly, AnomalyKind, MemoryBudget, Result};

use super::{Lease, MultiDatabase, backup::portable_attachment_files, no_writer, sql_checkpoint::RunPack, timing};
use crate::{
    journal::Stream,
    replay::{ClosureInputs, Committed, JournalCoordinates},
};
use rtdb_stream_journal::Lsn;

/// Everything a checkpoint needs, captured under the database lock without
/// store I/O or serialization.
pub struct CheckpointCapture {
    lease: Lease,
    generation: u64,
    through: Lsn,
    coordinates: JournalCoordinates,
    store_purge_floor: u64,
    store_holds: Vec<OrderedStoreHold>,
    journal_holds: Vec<Hold>,
    transactions: TransactState,
    closure: ClosureInputs,
    slot: ReservedManifest,
    sql: Option<SqlCapture>,
}

struct SqlCapture {
    memory: Arc<MemoryBudget>,
    runs: ReservedFile,
    state: ReservedFile,
}

impl CheckpointCapture {
    /// The cut this checkpoint describes.
    pub fn through(&self) -> Lsn {
        self.through
    }
}

/// A checkpoint manifest uploaded for a captured cut and not yet announced.
pub struct PreparedCheckpoint {
    lease: Lease,
    generation: u64,
    through: Lsn,
    coordinates: JournalCoordinates,
    store_history_floor: u64,
    manifest: ObjectId,
}

impl PreparedCheckpoint {
    pub fn manifest(&self) -> ObjectId {
        self.manifest
    }

    pub fn through(&self) -> Lsn {
        self.through
    }
}

/// The store and keys a build needs, detached from the database.
pub struct CheckpointBuilder {
    #[cfg(feature = "dst")]
    inline_build: bool,
    stream: Stream,
    store: Arc<dyn ObjectStore>,
}

impl CheckpointBuilder {
    /// Resolves reachability from the captured closure, serializes the
    /// captured state, seals and uploads the manifest. Runs without the
    /// database lock.
    pub async fn build(&self, capture: CheckpointCapture) -> Result<PreparedCheckpoint> {
        IoRegion::in_class(IoClass::Background, self.build_checkpoint(capture)).await
    }

    async fn build_image<T: Send + 'static>(&self, build: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
        #[cfg(feature = "dst")]
        if self.inline_build {
            return build();
        }
        tokio::task::spawn_blocking(build).await
            .map_err(|error| Anomaly::fault("rtdb/checkpoint-build", error.to_string()))?
    }

    async fn build_checkpoint(&self, capture: CheckpointCapture) -> Result<PreparedCheckpoint> {
        let mut timing = timing::Phases::start();
        let closure = capture.closure.resolve(&self.stream, self.store.as_ref(), capture.lease.epoch).await?;
        let files = portable_attachment_files(&self.stream, self.store.as_ref(), capture.coordinates.origin).await?;
        closure.validate_publication(files.iter().copied())?;
        timing.mark("reachability");
        let (transactions, until, coordinates, store_purge_floor) =
            (capture.transactions, capture.lease.until, capture.coordinates, capture.store_purge_floor);
        let store_history_floor = transactions.index().store_history_floor();
        let mut sql = capture.sql;
        let pack = if let Some(sql) = &sql {
            match RunPack::build(transactions.index(), until, &sql.memory).await {
                Err(error) if error.is(AnomalyKind::ResourceExhausted) => None,
                result => result?,
            }
        } else {
            None
        };
        let pages = if let Some(pack) = pack {
            let memory = Arc::clone(&sql.as_ref().expect("SQL build has a budget").memory);
            let transactions = transactions.clone();
            match self.build_image(move || {
                pack.with_writer_pages(&transactions, until, coordinates, store_purge_floor, &memory)
            }).await {
                Err(error) if error.is(AnomalyKind::ResourceExhausted) => None,
                result => Some(result?),
            }
        } else {
            None
        };
        let (sql, payload) = if let Some((pack, ciphertext)) = pages {
            let sql = sql.take().expect("SQL checkpoint owns its file slots");
            let RunPack { metadata, ciphertext: runs, charges: _charges, .. } = pack;
            let runs = sql.runs.seal_run_pack(runs);
            let state = sql.state.seal_run_pack(ciphertext);
            tokio::try_join!(runs.put(self.store.as_ref()), state.put(self.store.as_ref()))?;
            (Some(SqlCheckpointFiles { runs: runs.id(), state: state.id() }), metadata)
        } else {
            let payload = self.build_image(move || {
                Committed::checkpoint_payload_in(&transactions, until, false, coordinates, store_purge_floor)
            }).await?;
            (None, payload)
        };
        let manifest = Manifest { sql, recovery_base: None, files, pins: closure.pins().cloned().collect(), store_holds: capture.store_holds, journal_holds: capture.journal_holds, payload };
        timing.mark("payload");
        let image = capture.slot.seal(self.stream.kms.as_ref(), capture.generation, &manifest).await?;
        timing.mark("seal");
        image.put(self.store.as_ref()).await?;
        self.stream.manifests.insert(image.manifest_summary(
            &manifest,
            Generation { database: self.stream.database, number: capture.generation },
        )?);
        timing.mark("put");
        timing.report_phase("deferred_build", self.stream.database, manifest.payload.len(), capture.through);
        Ok(PreparedCheckpoint {
            lease: capture.lease,
            generation: capture.generation,
            through: capture.through,
            coordinates: capture.coordinates,
            store_history_floor,
            manifest: image.id(),
        })
    }
}

#[cfg(feature = "dst")]
#[derive(Clone, Default)]
pub struct CheckpointTrimGate {
    armed: Arc<
        std::sync::Mutex<
            Option<(
                tokio::sync::oneshot::Sender<()>,
                tokio::sync::oneshot::Receiver<()>,
            )>,
        >,
    >,
}

#[cfg(feature = "dst")]
impl CheckpointTrimGate {
    pub fn arm(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (reached_tx, reached_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let previous = self
            .armed
            .lock()
            .expect("checkpoint trim gate lock poisoned")
            .replace((reached_tx, release_rx));
        assert!(previous.is_none(), "checkpoint trim gate is already armed");
        (reached_rx, release_tx)
    }

    pub(super) async fn pause_if_armed(&self) {
        let armed = self
            .armed
            .lock()
            .expect("checkpoint trim gate lock poisoned")
            .take();
        if let Some((reached, release)) = armed {
            let _ = reached.send(());
            let _ = release.await;
        }
    }
}

impl MultiDatabase {
    /// Charges the manifest summaries reachability keeps to `memory`. Without
    /// a budget, reachability reads every manifest from the store.
    pub fn with_manifest_budget(self, memory: Arc<rtdb_types::MemoryBudget>) -> Self {
        self.stream.manifests.charge_to(memory);
        self
    }

    pub fn with_sql_checkpoints(mut self, memory: Arc<MemoryBudget>) -> Self {
        self.sql_checkpoint_memory = Some(memory);
        self
    }

    /// Captures a deferred checkpoint of the current head once the retained
    /// suffix reaches `limit`. Cheap: one journal head read, a clone of the
    /// persistent transaction state and the closure inputs, and a manifest
    /// slot. Returns `None` when no checkpoint is due, this node is not the
    /// writer, or an erasure, key rotation or pending transaction must finish
    /// first.
    pub async fn capture_checkpoint(&mut self, limit: u64) -> Result<Option<CheckpointCapture>> {
        self.hydrate_cold_checkpoint_if_due(limit).await?;
        if self.authority().is_err() || !self.capture_due(limit) {
            return Ok(None);
        }
        let mut timing = timing::Phases::start();
        self.refresh().await?;
        timing.mark("refresh");
        let Ok(lease) = self.authority() else { return Ok(None) };
        let state = self.state();
        if !self.capture_due(limit) || !self.checkpoint_settled() {
            return Ok(None);
        }
        let (through, generation, coordinates) = (state.head, state.generation, state.coordinates);
        let store_purge_floor = state.store_purge_floor;
        let store_holds = state.store_holds.checkpoint();
        let journal_holds = state.holds.checkpoint();
        let closure = state.closure_inputs();
        let transactions = self.durable_transactions().clone();
        let objects = &mut self.writer.as_mut().ok_or_else(no_writer)?.objects;
        let sql = self.sql_checkpoint_memory.as_ref().filter(|_| coordinates.origin.is_none()).map(|memory| -> Result<_> {
            Ok(SqlCapture { memory: Arc::clone(memory), runs: objects.reserve_file()?, state: objects.reserve_file()? })
        }).transpose()?;
        let slot = objects.reserve_manifest()?;
        timing.mark("capture");
        timing.report_phase("deferred_capture", self.options.database, 0, through);
        #[cfg(feature = "dst")]
        self.checkpoint_boundary("checkpoint.captured").await?;
        #[cfg(feature = "dst")]
        if let Some(hook) = rtdb_types::dst_trace::checkpoint_capture_hook() { hook(through.0).await; }
        Ok(Some(CheckpointCapture {
            lease,
            generation,
            through,
            coordinates,
            store_purge_floor,
            store_holds,
            journal_holds,
            transactions,
            closure,
            slot,
            sql,
        }))
    }

    /// Keeps checkpoint CPU work on the simulation runtime so wall-clock worker
    /// completion cannot advance virtual time ahead of the checkpoint writes.
    #[cfg(feature = "dst")]
    pub fn with_checkpoint_effects(mut self, io: rtdb_stream_journal::testing::dst::Io) -> Self {
        self.checkpoint_effects = Some(io);
        self
    }

    #[cfg(feature = "dst")]
    pub fn with_checkpoint_trim_gate(mut self, gate: CheckpointTrimGate) -> Self {
        self.checkpoint_trim_gate = Some(gate);
        self
    }

    #[cfg(feature = "dst")]
    pub(super) async fn checkpoint_boundary(&self, operation: &str) -> Result<()> {
        use rtdb_stream_journal::testing::dst::{Effect, Owner};
        if let Some(io) = &self.checkpoint_effects {
            io.complete(Effect::new(Owner::Rtdb, self.options.database.to_string(), operation))
                .await
                .map_err(|error| Anomaly::fault("rtdb/dst-checkpoint", error.to_string()))?;
        }
        Ok(())
    }

    pub fn checkpoint_builder(&self) -> CheckpointBuilder {
        CheckpointBuilder {
            #[cfg(feature = "dst")]
            inline_build: self.checkpoint_effects.is_some(),
            stream: self.stream.clone(),
            store: Arc::clone(&self.store),
        }
    }

    /// Installs a prepared checkpoint through its cut. Returns
    /// [`Announcement::Invalidated`] when the writer epoch, key generation or
    /// restored history changed since the capture, or an erasure or key
    /// rotation started; the next bound check captures again.
    pub async fn announce_checkpoint(&mut self, prepared: PreparedCheckpoint) -> Result<Announcement> {
        let mut timing = timing::Phases::start();
        self.refresh().await?;
        let lease = self.authority()?;
        let checkpoint = Checkpoint {
            manifest: prepared.manifest,
            through: prepared.through.0,
            key_generation: prepared.generation,
            restore: false,
            recovery_operation: None,
        };
        let state = self.state();
        if lease.epoch != prepared.lease.epoch
            || prepared.through < state.journal_floor
            || state.latest_checkpoint.as_ref().is_some_and(|base| base.checkpoint.through >= prepared.through.0)
            || state.generation != prepared.generation
            || state.coordinates.offset != prepared.coordinates.offset
            || state.coordinates.origin != prepared.coordinates.origin
            || state.transactions.pending_erasure().is_some()
            || self.require_destroyed_generation().is_err()
            || !(prepared.through == state.head || state.announces_deferred(&checkpoint))
        {
            return Ok(Announcement::Invalidated);
        }
        timing.mark("validate");
        let announced = self.append_checkpoint(lease, checkpoint).await?;
        let result = if self.trim_refusal(prepared.through)?.is_some() {
            let base = self.state().checkpoint_at(announced)?;
            self.index_replay_checkpoint(lease, &base).await?;
            Announcement::Retained(prepared.manifest)
        } else {
            self.finish_checkpoint(lease, announced, prepared.lease.until, prepared.store_history_floor).await?;
            Announcement::Announced(prepared.manifest)
        };
        timing.mark("install");
        timing.report_phase("deferred_announce", self.options.database, 0, prepared.through);
        Ok(result)
    }
}

/// How the announcement of a prepared checkpoint ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Announcement {
    /// The checkpoint record committed and the journal was trimmed through its cut.
    Announced(ObjectId),
    /// A hold keeps the previous floor. The committed checkpoint can seed reads.
    Retained(ObjectId),
    /// The writer changed since the capture, so nothing was announced; its
    /// manifest is unreachable and collected like any orphan.
    Invalidated,
}

impl Announcement {
    pub fn manifest(self) -> Option<ObjectId> {
        match self {
            Self::Announced(manifest) => Some(manifest),
            Self::Retained(_) | Self::Invalidated => None,
        }
    }
}
