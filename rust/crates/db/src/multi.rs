use std::{collections::{BTreeMap, BTreeSet}, net::IpAddr, sync::{Arc, Weak}, time::Duration};

use rtdb_crypt::{Generation, Kms, tokens::TokenAuthority};
use rtdb_format::journal::{Checkpoint, Manifest, ObjectId, ObjectKind, Pin, Record};
use rtdb_index::branches::{BranchCut, BranchEffect, BranchIndex, store::{KeyRange, StoreWriterHandoff}};
use rtdb_lineage::{ApplicationStream, HandoffFence, SignedApplicationCut};
use rtdb_storage::ranked_admission::RankedAdmissionWriter;
use rtdb_storage::{IoClass, IoRegion};
use rtdb_stream_journal::{Epoch, Genesis, Journal, JournalError, Lsn, RetainedPrefix, StreamId};
use rtdb_store::{
    ObjectKey, ObjectStore, Reachability, StoredTokenKeys, VerifiedManifest, WriterObjects, read_manifest,
};
use rtdb_tx::transact::{
    Erasure, Receipt, ScopedTransact, Transact, TransactPipeline, TransactState,
    TransactionRecord,
};
use rtdb_types::{Anomaly, AnomalyCategory, EntityId, MemoryBudget, MemoryReservation, Result, TableRef, Timestamp, rtdb_v1::{Basis, MAIN_BRANCH}};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    journal::{Entry, Stream, journal_error, journal_head_regressed, next, retained_charge},
    placement::WriterAssignment,
    replay::{ChangeHistory, CheckpointTrace, Committed, JournalCoordinates, ReplayBase, ReplayError},
};

mod backup;
mod checkpoint_view;
mod cold_sql;
mod ordered_writer;
mod deferred;
mod handoff;
pub(crate) mod hold;
mod keeper_clock;
mod pin;
mod pipeline;
mod ranked;
mod read_fence;
mod rotation;
mod replay_protection;
mod retirement;
pub(crate) mod sql_checkpoint;
mod store_floor;
pub(crate) mod store_hold;
mod timed_store;
mod timing;
pub(crate) mod writer_checkpoint;
pub use backup::{BackupFileRelocation, BackupObjectReadback, CheckpointRef, HoldRef, InstalledBackup, PortableBackup, PreparedAttachmentReadback, PreparedAttachments, PreparedBackupFiles, PreparedCheckpointCache, PreparedCheckpointOffer, PreparedDelta, PreparedRecoveryBackup, PreparedReplaySource, RecoveryBackup, SalvageEvidence, SalvageSource, SalvagedBackup, VerifiedBackup};
pub(crate) use backup::PreparedRestore;
pub use handoff::ReleasedHolding;
pub use keeper_clock::{KeeperClock, KeeperTime};
pub use pin::{NativeCheckpointInstallation, NativeDependentCarrier, NativeDependentOriginal, PinnedExport};
pub use pipeline::WritePipeline;
pub use ranked::{RankedBuild, RankedFiles, RankedPublication};
use pipeline::{Append, AttemptError, Planned, receipt_for};
use rotation::ArmedRotation;
pub use rotation::RotationReceipt;
pub use retirement::{DeploymentRetirement, RetirementReadback};
pub use sql_checkpoint::{SqlRunSource, SqlRunView};
pub use store_hold::{StoreReadTurn, StoreVersionHold, StoreVersionHoldKey, StoreVersionHoldReply, StoreVersionHoldRequest};
pub use timed_store::{TimedStoreAppend, TimedStoreAuthorizer, TimedStoreCommitment, TimedStoreReceipt};

pub struct SqlCheckpoint {
    pub cut: BranchCut,
    pub changed: BTreeMap<TableRef, BTreeSet<EntityId>>,
    pub source: SqlRunSource,
    _memory: Arc<MemoryReservation>,
}

/// Wakes a waiter when its residence applies a new journal position, or when the journal holds an entry the residence has not applied, such as one another writer appended.
/// It never holds the residence, so the waiter reads afresh after each wake.
pub struct AppliedWatch {
    applied: tokio::sync::watch::Receiver<u64>,
    stream: Stream,
}

impl AppliedWatch {
    pub fn position(&self) -> u64 { *self.applied.borrow() }

    /// Marks the residence's current applied position seen.
    pub fn mark_seen(&mut self) {
        let _ = self.applied.borrow_and_update();
    }

    /// Returns at `until`, or once the residence applies a position not marked seen, or once the journal holds an entry past the residence's applied position.
    pub async fn changed(&mut self, until: tokio::time::Instant) -> Result<()> {
        let applied = Lsn(*self.applied.borrow());
        tokio::select! {
            changed = self.applied.changed() => changed.map_err(|_| Anomaly::new(
                AnomalyCategory::Unavailable, "rtdb/residence-closed", "The database residence closed",
            )),
            held = self.stream.wait_after(applied, until) => held,
            _ = tokio::time::sleep_until(until) => Ok(()),
        }
    }

    /// Waits until this residence applies a local journal position not yet marked seen,
    /// without starting a journal long poll.
    pub async fn local_changed(&mut self) -> Result<()> {
        self.applied.changed().await.map_err(|_| Anomaly::new(
            AnomalyCategory::Unavailable, "rtdb/residence-closed", "The database residence closed",
        ))
    }

    /// Waits until this residence's applied position reaches at least `target`.
    pub async fn wait_local_at_least(&mut self, target: u64) -> Result<()> {
        self.applied
            .wait_for(|&applied| applied >= target)
            .await
            .map(|_| ())
            .map_err(|_| Anomaly::new(
                AnomalyCategory::Unavailable, "rtdb/residence-closed", "The database residence closed",
            ))
    }
}

#[derive(Clone)]
pub struct GenerationChecker {
    database: Uuid,
    kms: Arc<dyn Kms>,
}

impl GenerationChecker {
    pub async fn check(&self, generation: u64) -> Result<()> {
        self.kms
            .check_readable(Generation {
                database: self.database,
                number: generation,
            })
            .await
    }
}

/// Passive handle that checks live journal quorum head without holding `MultiDatabase`.
#[derive(Clone)]
pub struct ExactQuorumHeadProbe {
    stream: Stream,
}

impl ExactQuorumHeadProbe {
    pub async fn head(&self) -> Result<u64> {
        Ok(self.stream.head().await?.0)
    }

    pub fn require_at_least(head: u64, committed: u64) -> Result<()> {
        if head < committed {
            return Err(journal_head_regressed(Lsn(head), Lsn(committed)));
        }
        Ok(())
    }
}

#[derive(Clone)]
struct VerifiedExactState {
    incarnation: [u8; 16],
    index: BranchIndex,
    generation: u64,
    committed_head: u64,
    has_checkpoint_base: bool,
}

/// Passive snapshot returned by `ExactQuorumMirror::probe`.
pub struct ExactMirrorView {
    pub index: BranchIndex,
    pub generation: u64,
    pub committed_head: u64,
    pub has_checkpoint_base: bool,
    pub probe: ExactQuorumHeadProbe,
}

/// Monitor Object mirroring the latest verified in-memory `BranchIndex` for
/// lock-free `At::Exactly(basis)` and unchanged-head `At::AtLeast(basis)` probes
/// without contending on `MultiDatabase`.
#[derive(Clone)]
pub struct ExactQuorumMirror {
    stream: Stream,
    snapshot: Arc<std::sync::RwLock<Option<VerifiedExactState>>>,
}

impl ExactQuorumMirror {
    pub fn probe(&self, basis: Basis) -> Option<ExactMirrorView> {
        let guard = self.snapshot.read().unwrap_or_else(|e| e.into_inner());
        let state = guard.as_ref()?;
        if basis.incarnation() != state.incarnation || basis > state.index.head().basis {
            return None;
        }
        Some(ExactMirrorView {
            index: state.index.clone(),
            generation: state.generation,
            committed_head: state.committed_head,
            has_checkpoint_base: state.has_checkpoint_base,
            probe: ExactQuorumHeadProbe { stream: self.stream.clone() },
        })
    }
}

pub struct MultiOptions {
    pub database: Uuid,
    /// The journal stream holding the database: the one its binding in the
    /// root stream names.
    pub stream: StreamId,
    pub node: IpAddr,
    pub lease_micros: i64,
    pub drift_micros: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role {
    Follower,
    Writer(Epoch),
}

#[derive(Clone, Copy)]
struct Lease {
    epoch: Epoch,
    until: i64,
}

#[derive(Clone, Copy)]
struct JournalBudget {
    byte_limit: Option<u64>,
    retained_bytes: Option<u64>,
    retained_records: u64,
}

pub const JOURNAL_CHECKPOINT_RECORDS: u64 = 131_072;
const JOURNAL_MAX_RECORDS: u64 = 2 * JOURNAL_CHECKPOINT_RECORDS;
const JOURNAL_RECORD_RESERVE: u64 = 4_096;
const HISTORICAL_RETRY_MICROS: i64 = 100_000;

#[derive(Clone, Copy)]
enum JournalAppend {
    Transaction,
    Control,
    Settlement,
    Checkpoint,
    EstablishLease,
}

impl JournalAppend {
    fn limit(self, total: u64, reserve: u64) -> u64 {
        match self {
            Self::Transaction => total - total / 4,
            Self::Control => total - 3 * reserve,
            Self::Settlement => total - 2 * reserve,
            Self::Checkpoint => total - reserve,
            Self::EstablishLease => total,
        }
    }
}

impl JournalBudget {
    fn admit(self, records: u64, bytes: u64, append: JournalAppend) -> Result<()> {
        let record_limit = append.limit(JOURNAL_MAX_RECORDS, JOURNAL_RECORD_RESERVE);
        let exceeds_bytes = self.byte_limit.is_some_and(|total| {
            let limit = append.limit(total, (total / 16).min(4_096));
            let retained = self.retained_bytes.unwrap_or_else(|| match append {
                JournalAppend::Transaction => total,
                _ => 0,
            });
            bytes > limit.saturating_sub(retained)
        });
        if records > record_limit.saturating_sub(self.retained_records) || exceeds_bytes {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/journal-checkpoint-pressure",
                "The retained journal needs a checkpoint before accepting another append"));
        }
        Ok(())
    }
}

struct Writer {
    lease: Lease,
    restore_operation: Option<Uuid>,
    pipeline: TransactPipeline,
    acknowledged: Lsn,
    recovering: bool,
    checkpoint_pressure: bool,
    replay_bookmark: Option<Lsn>,
    rotation: Option<ArmedRotation>,
    objects: WriterObjects,
    uploaded: BTreeSet<ObjectId>,
    reclaimed_store_history_through: Option<Lsn>,
    retired_store_checkpoints: BTreeSet<ObjectId>,
}

/// One serialized database residence. The owner drives ticks and serving calls.
#[cfg(feature = "dst")]
pub use deferred::CheckpointTrimGate;

pub struct MultiDatabase {
    options: MultiOptions,
    stream: Stream,
    store: Arc<dyn ObjectStore>,
    clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    keeper_clock: Option<Arc<dyn keeper_clock::KeeperClock>>,
    token_keys: Arc<StoredTokenKeys>,
    tokens: TokenAuthority,
    row_custody: bool,
    ranked_admission: Option<Arc<dyn RankedAdmissionWriter>>,
    sql_checkpoint_memory: Option<Arc<MemoryBudget>>,
    #[cfg(feature = "dst")]
    checkpoint_effects: Option<rtdb_stream_journal::testing::dst::Io>,
    #[cfg(feature = "dst")]
    checkpoint_trim_gate: Option<CheckpointTrimGate>,
    cold_sql: Option<cold_sql::ColdWriter>,
    committed: Option<Committed>,
    exact_mirror: Arc<std::sync::RwLock<Option<VerifiedExactState>>>,
    historical_retry_at: Option<i64>,
    ordered_handoff: Option<u128>,
    applied: tokio::sync::watch::Sender<u64>,
    writer: Option<Writer>,
    candidate: Option<Lease>,
    last_allocated: Epoch,
    competing_seal: Option<Lease>,
    handoff_fence: Option<HandoffFence>,
    startup_only: bool,
    assigned_follower: Weak<()>,
    store_reads: store_hold::StoreReads,
    /// Set once the journal moved backwards (`rtdb/journal-regressed`). Every
    /// later catch-up refuses with it: nothing rebuilds a rewound journal.
    regressed: Option<Anomaly>,
}

impl MultiDatabase {
    pub fn new(
        options: MultiOptions,
        journal: Arc<dyn Journal>,
        store: Arc<dyn ObjectStore>,
        kms: Arc<dyn Kms>,
        clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    ) -> Result<Self> {
        if store.protects_replay() && !kms.protects_replay_keys() {
            return Err(Anomaly::incorrect("rtdb/replay-custody", "Replicated replay requires independently protected generation keys"));
        }
        if options.drift_micros < 0
            || options.lease_micros <= options.drift_micros.saturating_mul(2)
        {
            return Err(Anomaly::incorrect(
                "rtdb/invalid-writer-lease",
                "Writer lease must exceed twice the clock drift",
            ));
        }
        let token_keys = Arc::new(StoredTokenKeys::new(
            Arc::clone(&store), format!("~rtdb-v1/{}", options.database.simple()), options.database, 1,
        ));
        let tokens = TokenAuthority::new(options.database, Arc::clone(&kms), token_keys.clone());
        Ok(Self {
            stream: Stream::new(options.database, options.stream, journal, kms),
            options,
            store,
            clock,
            keeper_clock: None,
            token_keys,
            tokens,
            row_custody: false,
            ranked_admission: None,
            committed: None,
            exact_mirror: Arc::new(std::sync::RwLock::new(None)),
            historical_retry_at: None,
            ordered_handoff: None,
            applied: tokio::sync::watch::channel(0).0,
            writer: None,
            candidate: None,
            last_allocated: Epoch(0),
            competing_seal: None,
            handoff_fence: None,
            startup_only: false,
            assigned_follower: Weak::new(),
            sql_checkpoint_memory: None,
            #[cfg(feature = "dst")]
            checkpoint_effects: None,
            #[cfg(feature = "dst")]
            checkpoint_trim_gate: None,
            cold_sql: None,
            store_reads: store_hold::StoreReads::default(),
            regressed: None,
        })
    }

    /// Initializes the database on its bound stream. A caller may supply a
    /// genesis with `with_stream_genesis` to create the stream here.
    pub async fn create(&self) -> Result<()> {
        self.stream.create().await?;
        if self.store.protects_replay() { self.stream.require_protected_journal().await?; }
        self.token_keys.install(self.stream.kms.as_ref(), 1).await?;
        self.stream.commission().await?;
        Ok(())
    }

    pub fn with_activation_scope(mut self, scope: crate::ActivationScope) -> Result<Self> {
        self.stream.activation_scope = Some(scope);
        Ok(self)
    }

    pub async fn check_activation_scope(&self, head: Lsn) -> Result<()> {
        self.stream.check_commissioning(head).await
    }

    pub async fn verify_replay_through(&mut self, through: Lsn) -> Result<Option<u64>> {
        let previous = self.committed.as_ref().map_or(Lsn(0), |state| state.head);
        self.catch_up(through).await?;
        self.require_active()?;
        let state = self.state();
        let base = previous.max(Lsn(state.floor.0.saturating_sub(1)));
        Ok(state.replay_charge_after(base).map(|(_, bytes)| bytes))
    }

    /// Bounds the retained journal funded by this residence before loading its checkpoint or replaying its suffix.
    pub async fn with_residence_journal_limit(mut self, bytes: u64) -> Result<Self> {
        let limit = self.stream.stream_quota_bytes.map_or(bytes, |quota| quota.min(bytes));
        let prefix = match self.stream.retained_prefix().await {
            Ok(prefix) => prefix,
            Err(JournalError::Unavailable) if self.stream.ordered_writer_grants => {
                let history = self.stream.history.as_ref().ok_or_else(no_writer)?;
                Some(history.historical_published_cut(self.stream.id).await.map_err(journal_error)?.prefix)
            }
            Err(JournalError::Unavailable) if !self.startup_only && self.handoff_fence.is_none() => {
                self.stream.published_prefix().await.map_err(crate::journal::journal_error)?
            }
            Err(error) => return Err(crate::journal::journal_error(error)),
        };
        let retained = prefix.and_then(|prefix| prefix.retained_bytes);
        if retained.is_none_or(|retained| retained > limit) {
            return Err(Anomaly::incorrect("rtdb/replay-capacity", "The signed retained journal does not fit the residence budget")
                .with_kind(rtdb_types::AnomalyKind::ResourceExhausted));
        }
        self.stream.stream_quota_bytes = Some(limit);
        Ok(self)
    }

    pub fn retained_journal_bytes(&self) -> Option<u64> {
        self.committed.as_ref().and_then(Committed::retained_bytes)
    }

    pub fn token_authority(&self) -> TokenAuthority { self.tokens.clone() }

    pub fn with_row_custody(mut self) -> Result<Self> {
        if !self.stream.kms.supports_durable_generation_retirement() {
            return Err(Anomaly::unsupported("rtdb/row-custody", "Multi row custody requires durable key retirement"));
        }
        self.row_custody = true;
        Ok(self)
    }

    pub fn supports_row_custody(&self) -> bool { self.row_custody }

    pub async fn finish_token_rotation(&mut self, generation: u64, unreadable_by: i64) -> Result<()> {
        self.refresh().await?;
        if self.state().generation < generation { return Err(no_writer()); }
        self.token_keys.rotate(self.stream.kms.as_ref(), generation, unreadable_by).await
    }

    pub async fn destroy_retired_token_key(&self, generation: u64) -> Result<()> {
        self.token_keys.destroy_retired(self.stream.kms.as_ref(), generation).await
    }

    /// Creates the journal stream from this genesis when the database is created.
    /// The genesis must name the stream specified by the database options.
    pub fn with_stream_genesis(mut self, genesis: Genesis) -> Result<Self> {
        self.stream = self.stream.with_genesis(genesis)?;
        Ok(self)
    }

    pub fn with_serving_authority(mut self, authority: Arc<dyn crate::ServingAuthority>) -> Self {
        self.stream.serving_authority = Some(authority);
        self
    }

    pub fn serving_authority(&self) -> Option<Arc<dyn crate::ServingAuthority>> {
        self.stream.serving_authority.clone()
    }

    pub fn activation_required(&self) -> bool {
        self.stream.activation_scope.is_some() || self.stream.serving_authority.is_some()
    }

    pub fn with_history_journal(mut self, journal: Arc<rtdb_stream_journal::StreamJournal>) -> Self {
        self.stream = self.stream.with_history(journal);
        self
    }

    pub fn with_prepared_checkpoints(mut self, checkpoints: Option<Arc<PreparedCheckpointCache>>) -> Self {
        self.stream.prepared_checkpoints = checkpoints;
        self
    }

    /// Enables catalog-only replay for an unpublished restore.
    pub fn with_staged_prepared_restore(mut self) -> Self {
        self.stream.staging_prepared_restore = true;
        self
    }

    pub fn with_handoff_fence(mut self, fence: HandoffFence, startup_only: bool) -> Self {
        self.handoff_fence = Some(fence);
        self.startup_only = startup_only;
        self
    }

    pub fn incarnation(&self) -> [u8; 16] {
        *self.options.database.as_bytes()
    }

    pub fn role(&self) -> Role {
        if let Some(cold) = self.cold_sql.as_ref().filter(|cold| self.before(cold.lease.until)) {
            return Role::Writer(cold.lease.epoch);
        }
        self.writer
            .as_ref()
            .filter(|writer| !writer.recovering && self.before(writer.lease.until))
            .map_or(Role::Follower, |writer| Role::Writer(writer.lease.epoch))
    }

    pub async fn tick(&mut self, assignment: &dyn WriterAssignment) -> Result<Role> {
        Box::pin(async move {
        if self.stream.staging_prepared_restore && self.stream.activation_scope.is_some() {
            return Ok(Role::Follower);
        }
        if self.assigned_follower.strong_count() != 0 {
            if let Err(error) = self.refresh().await {
                self.inspect_historical_follower(error).await?;
            }
            return Ok(Role::Follower);
        }
        if self.stream.ordered_writer_grants {
            return self.tick_ordered_writer(assignment).await;
        }
        let selected = assignment.preferred(self.options.database) == Some(self.options.node);
        if !self.startup_only && self.handoff_fence.is_none()
            && let Some(role) = self.try_activate_cold_sql(selected, assignment.is_known()).await? { return Ok(role); }
        self.recover_writer().await?;
        if let Err(error) = self.refresh_projection().await {
            if selected
                && error.code == "rtdb/journal-unavailable"
                && self.committed.is_some()
                && self.candidate.is_some_and(|lease| self.before(lease.until))
            {
                self.promote().await?;
                return Ok(self.role());
            }
            if selected && !self.startup_only && self.handoff_fence.is_none()
                && self.writer.is_none() && error.code == "rtdb/journal-unavailable"
            {
                return self.recover_from_published(error).await;
            }
            if !selected && !self.startup_only && self.handoff_fence.is_none() {
                return self.inspect_historical_follower(error).await;
            }
            return Err(error);
        }
        if self.state().retired.is_some() { return Ok(Role::Follower); }
        if let Some(writer) = &self.writer {
            let lease = writer.lease;
            self.refuse_pending(lease).await?;
            self.finish_pending_erasure().await?;
            if !selected && assignment.is_known() {
                self.append_writer_release(lease).await?;
                self.withdraw_writer();
                return Ok(Role::Follower);
            }
            if self.upper().saturating_add(self.options.lease_micros / 2) >= lease.until {
                self.renew().await?;
            }
            return Ok(self.role());
        }
        if selected {
            self.promote().await?;
        } else {
            self.candidate = None;
        }
        Ok(self.role())
        }).await
    }

    async fn recover_from_published(&mut self, unavailable: Anomaly) -> Result<Role> {
        let Some(history) = &self.stream.history else { return Err(unavailable); };
        let published = match history.recover_published_prefix(self.stream.id).await {
            Ok(published) => published,
            Err(error) => return self.inspect_historical_follower(journal_error(error)).await,
        };
        self.replay_published(published).await?;
        if self.state().retired.is_none() {
            self.promote().await?;
        }
        Ok(self.role())
    }

    async fn inspect_historical_follower(&mut self, unavailable: Anomaly) -> Result<Role> {
        if unavailable.code != "rtdb/journal-unavailable" || self.writer.is_some() || self.store.protects_replay() {
            return Err(unavailable);
        }
        let Some(history) = &self.stream.history else { return Err(unavailable); };
        let cut = history.historical_published_cut(self.stream.id).await.map_err(journal_error)?;
        if self.committed.as_ref().is_some_and(|state| state.head > cut.prefix.head) {
            // A historical observation can lag the state already applied.
            return Err(unavailable);
        }
        let previous = self.committed.take();
        let replayed = IoRegion::in_class(IoClass::Replay,
            Committed::read_historical(&self.stream, self.store.as_ref(), &cut, previous)).await
            .map_err(|error| self.keep_replayed(error))?;
        self.install_committed(replayed);
        // A selected follower still needs a fresh quorum before it can
        // acquire authority. Keep an expired lease from causing a tight poll.
        self.historical_retry_at = Some((self.clock)().0.saturating_add(HISTORICAL_RETRY_MICROS));
        Ok(Role::Follower)
    }

    async fn replay_published(&mut self, published: RetainedPrefix) -> Result<()> {
        let protected = self.store.protects_replay();
        if protected { self.stream.require_protected_journal().await?; }
        let previous = self.committed.take();
        if let Some(state) = previous.as_ref().filter(|state| state.head > published.head) {
            return Err(self.fail_regressed(journal_head_regressed(published.head, state.head)));
        }
        let previous = previous.filter(|state| !protected || !state.projected);
        let replayed = IoRegion::in_class(IoClass::Replay,
            Committed::read_published(&self.stream, self.store.as_ref(), published, previous)).await
            .map_err(|error| match error {
                ReplayError::Failed { error, .. } if protected => error,
                error => self.keep_replayed(error),
            })?;
        self.require_published_replay(published, &replayed).await?;
        self.install_committed(replayed);
        Ok(())
    }

    async fn require_published_replay(&self, published: RetainedPrefix, replayed: &Committed) -> Result<()> {
        let protected = self.store.protects_replay();
        let admission = protected.then(|| replay_protection::decision::RetainedCut {
            head: published.head.0,
            floor: published.floor.0,
            checkpoint: published.checkpoint.map(|at| at.0),
        });
        if protected {
            if replayed.floor != replayed.journal_floor {
                return Err(journal_error(JournalError::Unavailable));
            }
            let base = replayed.base.as_ref().filter(|base| {
                base.checkpoint.through.checked_add(1) == Some(replayed.journal_floor.0)
            });
            let observed = replay_protection::decision::RetainedCut {
                head: replayed.head.0,
                floor: replayed.journal_floor.0,
                checkpoint: base.map(|base| base.announced.0),
            };
            if !replay_protection::decision::admits_publication(admission, observed) {
                return Err(journal_error(JournalError::Unavailable));
            }
            if let Some(base) = base {
                replay_protection::checkpoint(self.store.as_ref(), self.stream.kms.as_ref(), &base.checkpoint).await?;
            }
        }
        Ok(())
    }

    async fn promote(&mut self) -> Result<()> {
        Box::pin(async move {
        if self.has_staged_custody_hold() { return Ok(()); }
        let ((attempt, end), handed_off) = if let Some(claimed) = self.claim_handoff_fence().await? {
            (claimed, true)
        } else {
            if self.startup_only {
                return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/handoff-fenced",
                    "The certified handoff no longer owns the next writer epoch"));
            }
            if !self.observed_lapse() { return Ok(()); }
            self.confirm_clock().await?;
            if self.pending_writer_attempt(self.state().epoch).is_none()
                && let Some(history) = &self.stream.history
            {
                let sampled_after = self.lower();
                let published = match history.recover_published_prefix(self.stream.id).await {
                    Ok(published) => published,
                    Err(error) => return self.inspect_historical_follower(journal_error(error)).await.map(drop),
                };
                self.replay_published(published).await?;
                if self.state().retired.is_some()
                    || self.has_staged_custody_hold()
                    || self.state().lease.is_some_and(|(_, until)| until >= sampled_after)
                {
                    return Ok(());
                }
            }
            let Some(attempt) = self.writer_attempt(self.state().epoch)? else { return Ok(()); };
            let Some(sealed) = self.seal_attempt(attempt).await? else { return Ok(()); };
            (sealed, false)
        };
        self.catch_up(end).await?;
        if self.state().projected && self.state().retained_bytes().is_none() {
            self.refresh_with_projection(false).await?;
        }
        if self.has_staged_custody_hold() || (!handed_off && !self.observed_lapse()) || !self.before(attempt.until) {
            return Ok(());
        }
        self.candidate = None;
        self.last_allocated = attempt.epoch;
        self.refuse_pending(attempt).await?;
        self.state()
            .reachability(&self.stream, self.store.as_ref(), attempt.epoch)
            .await?;
        if self.before(attempt.until) {
            self.open_writer(attempt)?;
            if let Err(error) = self.finish_pending_erasure().await {
                self.withdraw_writer();
                return Err(error);
            }
            if let Err(error) = self
                .append_control(
                    attempt,
                    Record::Lease {
                        until: attempt.until,
                    },
                )
                .await
            {
                self.withdraw_writer();
                return Err(error);
            }
            if rtdb_types::dst_trace::enabled() {
                let state = self.state();
                if let Some(base) = &state.base && let Some(store_position) = state.checkpoint_store_position(base) {
                    state.replay_trace.observe(&self.stream, base, attempt.epoch, state.journal_floor, end,
                        store_position, "full_replay");
                }
            }
        }
        Ok(())
        }).await
    }

    async fn claim_handoff_fence(&mut self) -> Result<Option<(Lease, Lsn)>> {
        let Some(fence) = self.handoff_fence else { return Ok(None); };
        let Some(epoch) = fence.epoch.0.checked_add(1).map(Epoch) else {
            self.handoff_fence = None;
            return Ok(None);
        };
        let state = self.state();
        if state.head != fence.cut.through || state.epoch > fence.epoch ||
            state.lease.is_some_and(|(writer, _)| writer >= fence.epoch) ||
            self.last_allocated >= epoch || fence.cut.stream != self.stream.id
        {
            self.handoff_fence = None;
            return Ok(None);
        }
        let history = self.stream.history.as_ref().ok_or_else(no_writer)?;
        let proof = history.cut(self.stream.id, fence.cut.through).await.map_err(journal_error)?;
        let cut = SignedApplicationCut::verify(&proof, ApplicationStream {
            stream: self.stream.id, anchor: history.anchor(),
        })?;
        if cut != fence.cut { return Err(journal_error(JournalError::Corrupted)); }
        let verified_epoch = history.verified_writer_epoch(self.stream.id).await.map_err(journal_error)?;
        let retry = self.candidate.filter(|candidate| candidate.epoch == epoch && self.before(candidate.until));
        if verified_epoch != fence.epoch && !(verified_epoch == epoch && retry.is_some()) {
            self.handoff_fence = None;
            self.candidate = None;
            if verified_epoch > fence.epoch { self.note_competing_seal(verified_epoch); }
            return Ok(None);
        }
        self.confirm_clock().await?;
        let attempt = retry.unwrap_or_else(|| Lease { epoch, until: self.lease_end() });
        self.candidate = Some(attempt);
        // The quorum has already certified the lower fence. Proposing only its
        // immediate successor refuses every higher promise and every other
        // proposer's claim at the same epoch.
        let claimed = self.seal_attempt(attempt).await?;
        self.handoff_fence = None;
        if claimed.is_some_and(|(_, head)| head != cut.through) {
            self.candidate = None;
            self.note_competing_seal(epoch);
            return Err(journal_error(JournalError::Corrupted));
        }
        if claimed.is_some() {
            tracing::info!(stream = ?self.stream.id, fence_epoch = fence.epoch.0, writer_epoch = epoch.0,
                "Writer claimed a certified handoff fence");
        }
        Ok(claimed)
    }

    fn open_writer(&mut self, lease: Lease) -> Result<()> {
        self.writer = Some(Writer {
            lease,
            restore_operation: None,
            pipeline: self.new_pipeline()?,
            acknowledged: self.state().head,
            recovering: false,
            checkpoint_pressure: false,
            replay_bookmark: None,
            rotation: None,
            objects: WriterObjects::new(self.options.database, lease.epoch.0),
            uploaded: BTreeSet::new(),
            reclaimed_store_history_through: None,
            retired_store_checkpoints: BTreeSet::new(),
        });
        Ok(())
    }

    /// Seals a commissioned candidate for a single restore under the selected operation.
    pub async fn begin_staged_restore(&mut self, operation: Uuid) -> Result<()> {
        if self.stream.ordered_writer_grants || operation.is_nil() || !self.stream.staging_prepared_restore
            || self.stream.activation_scope.is_none() || self.stream.serving_authority.is_some()
        {
            return Err(no_writer());
        }
        let journal = self.stream.history.as_ref().ok_or_else(no_writer)?;
        let stream = self.stream.id;
        let view = journal.retained_prefix(stream).await.map_err(journal_error)?;
        if view.head != Lsn(1) || view.floor != Lsn(1) {
            return Err(no_writer());
        }
        self.confirm_clock().await?;
        let current = journal.verified_writer_epoch(stream).await.map_err(journal_error)?;
        let epoch = Epoch(next(Lsn(current.0))?.0);
        if self.stream.seal(epoch).await.map_err(journal_error)? != Lsn(1) {
            return Err(no_writer());
        }
        self.refresh_with_projection(false).await?;
        if self.state().head != Lsn(1) || self.state().records.as_slice() != [Record::Commissioned] {
            return Err(no_writer());
        }
        self.open_writer(Lease { epoch, until: self.lease_end() })?;
        self.writer.as_mut().expect("opened staged writer").restore_operation = Some(operation);
        Ok(())
    }

    fn pending_writer_attempt(&self, observed: Epoch) -> Option<Lease> {
        let seen = observed.max(self.last_allocated);
        self.candidate.filter(|lease| lease.epoch > seen && self.before(lease.until))
    }

    fn writer_attempt(&mut self, observed: Epoch) -> Result<Option<Lease>> {
        if let Some(attempt) = self.pending_writer_attempt(observed) {
            return Ok(Some(attempt));
        }
        let seen = observed.max(self.last_allocated);
        let epoch = match self.competing_seal.filter(|lease| lease.epoch > seen) {
            Some(lease) if !self.observed_deadline(lease.until) => return Ok(None),
            Some(lease) => lease.epoch,
            None => seen,
        };
        let attempt = Lease { epoch: Epoch(next(Lsn(epoch.0))?.0), until: self.lease_end() };
        self.candidate = Some(attempt);
        Ok(Some(attempt))
    }

    /// Seals the attempt's epoch. Returns `None` when a competing writer or
    /// a keeper's seal holds the stream; the lease rule decides the takeover.
    async fn seal_attempt(&mut self, attempt: Lease) -> Result<Option<(Lease, Lsn)>> {
        match self.stream.seal(attempt.epoch).await {
            Ok(end) => Ok(Some((attempt, end))),
            Err(JournalError::Fenced { current }) => {
                self.candidate = None;
                self.note_competing_seal(current);
                Ok(None)
            }
            Err(error) => Err(journal_error(error)),
        }
    }

    fn note_competing_seal(&mut self, epoch: Epoch) {
        if self.competing_seal.is_none_or(|lease| epoch > lease.epoch) {
            self.competing_seal = Some(Lease {
                epoch,
                until: self.lease_end(),
            });
        }
    }

    async fn renew(&mut self) -> Result<()> {
        let current = self.authority()?;
        self.confirm_clock_to_renew().await?;
        let until = self.lease_end();
        if self.writer.as_ref().is_some_and(|writer| writer.restore_operation.is_some()) {
            let head = self.stream.confirm_writer_head(current.epoch).await.map_err(journal_error)?;
            if head != Lsn(1) { return Err(no_writer()); }
            self.writer.as_mut().ok_or_else(no_writer)?.lease.until = until;
            return Ok(());
        }
        if until > current.until {
            let started = std::time::Instant::now();
            let head = self.state().head;
            let renewed = self.append_control(current, Record::Lease { until }).await;
            tracing::debug!(database = %self.options.database, epoch = ?current.epoch, ?head,
                previous_until_micros = current.until, next_until_micros = until,
                elapsed_micros = started.elapsed().as_micros(), refusal = renewed.as_ref().err().map(|error| error.code.as_str()),
                "Ordered journal writer lease renewal");
            renewed?;
            self.writer.as_mut().ok_or_else(no_writer)?.lease.until = until;
        }
        Ok(())
    }

    async fn refuse_pending(&mut self, lease: Lease) -> Result<()> {
        if let Some(terminal) = self.state().transactions.recover_pending() {
            if self.writer.is_some() {
                self.withdraw_writer();
                return Err(no_writer());
            }
            self.append(lease, envelope(terminal, self.state().coordinates)?).await?;
        }
        Ok(())
    }

    pub async fn transact(&mut self, request: &Transact) -> Result<Receipt> {
        self.transact_in(request, None).await
    }

    pub async fn transact_scoped(
        &mut self,
        request: &Transact,
        scope: ScopedTransact<'_>,
    ) -> Result<Receipt> {
        self.transact_in(request, Some(scope)).await
    }

    async fn transact_in(
        &mut self,
        request: &Transact,
        scope: Option<ScopedTransact<'_>>,
    ) -> Result<Receipt> {
        let result = Box::pin(self.transact_serial(request, scope)).await;
        if result.is_err() {
            Box::pin(self.recover_after_failure()).await;
        }
        self.project_receipt(result?, scope)
    }

    async fn transact_serial(
        &mut self,
        request: &Transact,
        scope: Option<ScopedTransact<'_>>,
    ) -> Result<Receipt> {
        self.refresh().await?;
        self.require_active()?;
        if request.uses_erasure() {
            self.finish_pending_erasure().await?;
            if self.rotation_destroyed() && self.check_erase_storage(self.authority()?).await.is_ok() {
                self.checkpoint(Vec::new()).await?;
            }
        }
        let claims = self
            .tokens
            .verify_claims_in(request.claims(), scope.map(|scope| scope.labels))
            .await;
        let write = match self.decide_one(request, scope, &claims).await? {
            Planned::Answer(receipt) => return Ok(receipt),
            Planned::Append(write) => write,
        };
        let lease = self.authority()?;
        if request.uses_erasure() && write_erases(&write)?
            && let Err(error) = self.check_erase_storage(lease).await
        {
            let pipeline = self.new_pipeline()?;
            self.writer.as_mut().ok_or_else(no_writer)?.pipeline = pipeline;
            return Err(error);
        }
        let original = write.at;
        let (upper, receipts) = self.commit_one(lease, write).await?;
        if request.window.before.is_none() {
            let receipt = receipt_for(receipts, self.state().coordinates.position(original)?, &request.key)?;
            return self.complete_erase_receipt(receipt, scope).await;
        }
        let (terminal, _) = self
            .decide_terminal(lease, original, upper)
            .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
        let position = terminal.at;
        let (_, receipts) = self.commit_one(lease, terminal).await?;
        let receipt = receipt_for(receipts, self.state().coordinates.position(position)?, &request.key)?;
        self.complete_erase_receipt(receipt, scope).await
    }

    pub async fn original_custody_receipt(&mut self, key: &[u8], basis: Basis) -> Result<Receipt> {
        self.refresh().await?;
        self.require_active()?;
        self.durable_transactions().original_custody_receipt(key, basis)
    }

    pub async fn store_writer_handoff_receipt(&mut self, handoff: StoreWriterHandoff) -> Result<Receipt> {
        self.confirm_linearizable().await?;
        self.require_active()?;
        self.durable_transactions().store_writer_handoff_receipt(handoff)
    }

    pub async fn original_writer_receipt(&mut self, key: &[u8], basis: Basis) -> Result<Receipt> {
        self.refresh().await?;
        self.require_active()?;
        self.durable_transactions().original_writer_receipt(key, basis)
    }

    pub async fn original_line_creation_receipt(&mut self, key: &[u8], basis: Basis) -> Result<Receipt> {
        self.refresh().await?;
        self.require_active()?;
        self.durable_transactions().original_line_creation_receipt(key, basis)
    }

    pub async fn tx_status(&mut self, key: &[u8]) -> Result<Receipt> {
        self.tx_status_in(key, None).await
    }

    pub async fn tx_status_scoped(
        &mut self,
        key: &[u8],
        scope: ScopedTransact<'_>,
    ) -> Result<Receipt> {
        self.tx_status_in(key, Some(scope)).await
    }

    async fn tx_status_in(
        &mut self,
        key: &[u8],
        scope: Option<ScopedTransact<'_>>,
    ) -> Result<Receipt> {
        self.refresh().await?;
        self.require_active()?;
        let receipt = self.current_tx_status(key, scope)?;
        if receipt.erasure == Some(Erasure::Pending) {
            return Err(erasure_pending());
        }
        self.project_receipt(receipt, scope)
    }

    fn current_tx_status(&self, key: &[u8], scope: Option<ScopedTransact<'_>>) -> Result<Receipt> {
        let writer = self.writer.as_ref().filter(|writer| !writer.recovering);
        match (writer, scope) {
            (Some(writer), Some(scope)) => writer.pipeline.tx_status_scoped(key, scope),
            (Some(writer), None) => writer.pipeline.tx_status(key),
            (None, Some(scope)) => self.state().transactions.tx_status_scoped(key, scope),
            (None, None) => self.state().transactions.tx_status(key),
        }
    }

    fn project_receipt(
        &self,
        receipt: Receipt,
        scope: Option<ScopedTransact<'_>>,
    ) -> Result<Receipt> {
        match scope {
            Some(scope) => self
                .durable_transactions()
                .project_receipt(receipt, scope.labels),
            None => Ok(receipt),
        }
    }

    pub async fn fresh_index(&mut self) -> Result<&BranchIndex> {
        self.refresh_projection().await?;
        self.require_active()?;
        Ok(self.durable_transactions().index())
    }

    pub async fn fresh_view(&mut self) -> Result<(BranchIndex, u64)> {
        self.refresh_projection().await?;
        self.require_active()?;
        let state = self.state();
        Ok((
            self.durable_transactions().index().clone(),
            state.generation,
        ))
    }

    /// Returns a lock-free mirror of the latest verified in-memory state for
    /// `At::Exactly(basis)` reads.
    pub fn exact_mirror(&self) -> ExactQuorumMirror {
        ExactQuorumMirror {
            stream: self.stream.clone(),
            snapshot: Arc::clone(&self.exact_mirror),
        }
    }

    pub(crate) fn clear_exact_mirror(&self) {
        *self.exact_mirror.write().unwrap_or_else(|e| e.into_inner()) = None;
    }

    fn publish_exact_mirror(&self) {
        let next = if self.cold_sql.is_some() || !self.stream.ordered_writer_grants {
            None
        } else {
            self.committed.as_ref().and_then(|state| {
                if state.retired.is_some() || state.projected {
                    return None;
                }
                let index = self.durable_transactions().index();
                if index.has_custody_groups() || index.last_erased().is_some() {
                    return None;
                }
                Some(VerifiedExactState {
                    incarnation: self.incarnation(),
                    index: index.clone(),
                    generation: state.generation,
                    committed_head: state.head.0,
                    has_checkpoint_base: state.base.is_some(),
                })
            })
        };
        *self.exact_mirror.write().unwrap_or_else(|e| e.into_inner()) = next;
    }

    /// Returns an already-verified in-memory view covering `basis` together with a
    /// lock-free quorum head probe, so exact historical cuts do not need to replay
    /// newer writes past `basis` while still verifying live journal quorum.
    pub fn exact_quorum_probe(&self, basis: Basis) -> Option<ExactMirrorView> {
        if self.cold_sql.is_some() || !self.stream.ordered_writer_grants {
            return None;
        }
        let state = self.committed.as_ref()?;
        if state.retired.is_some() || state.projected {
            return None;
        }
        let index = self.durable_transactions().index();
        if index.has_custody_groups() || index.last_erased().is_some() {
            return None;
        }
        if basis.incarnation() != self.incarnation() || basis > index.head().basis {
            return None;
        }
        Some(ExactMirrorView {
            index: index.clone(),
            generation: state.generation,
            committed_head: state.head.0,
            has_checkpoint_base: state.base.is_some(),
            probe: ExactQuorumHeadProbe { stream: self.stream.clone() },
        })
    }

    pub fn sql_checkpoint(&self, memory: &Arc<MemoryBudget>) -> Result<Option<SqlCheckpoint>> {
        let Some(state) = &self.committed else { return Ok(None) };
        let Some(base) = &state.base else { return Ok(None) };
        if base.checkpoint.key_generation != state.generation { return Ok(None); }
        let source = SqlRunSource::new(self.stream.database, base.checkpoint.clone(), Arc::clone(&self.store), Arc::clone(&self.stream.kms));
        let index = self.durable_transactions().index();
        let floor = Basis::new(self.incarnation(), state.coordinates.position(state.floor)?);
        let Some(cut) = index.before(floor)? else { return Ok(None) };
        if !index.can_overlay_sql_checkpoint(cut.basis) { return Ok(None); }
        let (groups, _) = state.retained_effects();
        let suffix = groups.partition_point(|group| group.cut.basis <= cut.basis);
        let writes = groups[suffix..].iter().flat_map(|group| &group.effects).filter_map(|effect| match effect {
            BranchEffect::Write { branch, table, event } if branch == MAIN_BRANCH => Some((table, &event.id)),
            _ => None,
        });
        let bytes = writes.clone().fold(0usize, |bytes, (table, id)| {
            let id_bytes = match id {
                EntityId::Binary(value) => value.len(),
                EntityId::String(value) => value.len(),
                EntityId::Keyword(value) => value.as_str().len(),
                EntityId::Integer(_) | EntityId::Uuid(_) => 0,
            };
            bytes.saturating_add(256 + table.schema.len() + table.table.len()).saturating_add(id_bytes)
        });
        let Some(reservation) = memory.try_reserve(bytes) else { return Ok(None) };
        let mut changed: BTreeMap<TableRef, BTreeSet<EntityId>> = BTreeMap::new();
        for (table, id) in writes {
            changed.entry(table.clone()).or_default().insert(id.clone());
        }
        Ok(Some(SqlCheckpoint { cut, changed, source, _memory: reservation }))
    }

    pub async fn assign_follower(&mut self, owner: &Arc<()>) -> Result<()> {
        if self.writer.is_some() || self.candidate.is_some() || self.assigned_follower.strong_count() != 0 {
            return Err(follower_unavailable());
        }
        self.refresh_projection().await?;
        self.require_active()?;
        self.assigned_follower = Arc::downgrade(owner);
        Ok(())
    }

    pub fn follower_view(&self, owner: &Arc<()>) -> Result<(BranchIndex, u64)> {
        let state = self.follower_state(owner)?;
        Ok((state.transactions.index().clone(), state.generation))
    }

    pub async fn check_follower_store_basis(&self, owner: &Arc<()>, basis: Basis, ranges: &[KeyRange]) -> Result<()> {
        self.follower_state(owner)?.require_retained_store_delivery(&self.stream, basis, basis, ranges).await
    }

    /// The final byte reply must still admit its oldest consulted basis.
    pub async fn check_local_store_basis(&mut self, basis: Basis, ranges: &[KeyRange], turn: Option<&StoreReadTurn>) -> Result<()> {
        self.refresh().await?;
        self.require_active()?;
        if basis.incarnation() != self.incarnation() {
            return Err(Anomaly::incorrect("rtdb/foreign-basis", "The basis belongs to another database incarnation"));
        }
        let turn = turn.ok_or_else(store_hold::stale_read_turn)?;
        self.require_local_store_turn(basis, turn).await?;
        let state = self.state();
        state.require_retained_store_delivery(&self.stream, turn.retained_from(), basis, ranges).await?;
        self.check_generation(state.generation).await?;
        turn.require_unexpired(self.upper())
    }

    fn follower_state(&self, owner: &Arc<()>) -> Result<&Committed> {
        if !self.assigned_follower.ptr_eq(&Arc::downgrade(owner)) || self.writer.is_some() {
            return Err(follower_unavailable());
        }
        self.require_active()?;
        self.committed.as_ref().ok_or_else(follower_unavailable)
    }

    pub async fn follower_writer_head(&mut self, owner: &Arc<()>) -> Result<(Basis, u64)> {
        self.follower_state(owner)?;
        self.refresh().await?;
        let state = self.follower_state(owner)?;
        if !state.lease.is_some_and(|(epoch, until)| epoch == state.epoch && self.before(until)) {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/follower-progress-unavailable", "The committed journal has no current writer lease"));
        }
        let index = state.transactions.index();
        let cut = index.head();
        Ok((cut.basis, index.applied_position(cut)?))
    }

    pub async fn fresh_history(&mut self) -> Result<ChangeHistory<'_>> {
        self.fresh_history_since(None).await
    }

    /// Retained change groups after the supplied cursor, or the complete retained suffix.
    pub async fn fresh_history_since(&mut self, after: Option<Basis>) -> Result<ChangeHistory<'_>> {
        self.refresh_with_projection(after.is_some()).await?;
        self.require_active()?;
        let mut coverage = self.state().change_history_coverage()?;
        if let Some(after) = after && after.incarnation() == self.incarnation()
            && coverage.needs_replay(after.position())
        {
            self.refresh_with_projection(false).await?;
            self.require_active()?;
            coverage = self.state().change_history_coverage()?;
        }
        let state = self.state();
        let index = self.durable_transactions().index();
        let after_floor = coverage.after_floor().max(index.store_history_floor());
        let (groups, store_touches) = state.retained_effects();
        Ok(ChangeHistory {
            index,
            after_floor,
            through: state.coordinates.position(state.head)?,
            generation: state.generation,
            groups,
            store_touches,
            now: (self.clock)(),
        })
    }

    pub async fn check_generation(&self, generation: u64) -> Result<()> {
        self.generation_checker().check(generation).await
    }

    pub fn generation_checker(&self) -> GenerationChecker {
        GenerationChecker {
            database: self.options.database,
            kms: Arc::clone(&self.stream.kms),
        }
    }

    pub fn generation(&self) -> Option<u64> {
        self.committed.as_ref().map(|state| state.generation).or_else(|| self.cold_sql.as_ref().map(cold_sql::ColdWriter::generation))
    }

    /// Watches the journal position this residence has applied, and the journal past it.
    pub fn watch_applied(&self) -> AppliedWatch {
        AppliedWatch { applied: self.applied.subscribe(), stream: self.stream.clone() }
    }

    /// Duration until the next lease renewal, predecessor or competing-seal lapse,
    /// or armed key-rotation destruction deadline, relative to this residence's clock.
    pub fn next_deadline(&self, assignment: &dyn WriterAssignment) -> Option<Duration> {
        if self.assigned_follower.strong_count() != 0
            || self.committed.as_ref().is_some_and(|state| state.retired.is_some())
        {
            return None;
        }
        let now = (self.clock)().0;
        let mut earliest: Option<i64> = None;
        let mut consider = |at: i64| {
            earliest = Some(earliest.map_or(at, |previous| previous.min(at)));
        };
        if let Some(lease) = self.writer.as_ref().map(|writer| writer.lease).or_else(|| self.cold_sql.as_ref().map(|cold| cold.lease)) {
            let renew_at = lease.until
                .saturating_sub(self.options.drift_micros)
                .saturating_sub(self.options.lease_micros / 2);
            consider(renew_at);
            if let Some(destroy_at) = self.writer.as_ref().and_then(|writer| writer.rotation).and_then(|armed| armed.pending_destruction_at()) {
                consider(destroy_at);
            }
        } else if assignment.preferred(self.options.database) == Some(self.options.node)
            && let Some(state) = &self.committed
        {
            if let Some((_, until)) = state.lease
                && !self.observed_deadline(until)
            {
                consider(until.saturating_add(self.options.drift_micros).saturating_add(1));
            } else {
                let seen = state.epoch.max(self.last_allocated);
                if let Some(lease) = self.competing_seal.filter(|lease| lease.epoch > seen)
                    && !self.observed_deadline(lease.until)
                {
                    consider(lease.until.saturating_add(self.options.drift_micros).saturating_add(1));
                } else {
                    consider(self.historical_retry_at.unwrap_or(now));
                }
            }
        }
        earliest.map(|at| Duration::from_micros(at.saturating_sub(now).max(0) as u64))
    }

    /// The next checkpoint wake position for the active writer.
    pub fn next_checkpoint_lsn(&self, limit: u64) -> Option<u64> {
        if let Some(cold) = &self.cold_sql {
            return Some(if cold.checkpoint_due(limit, self.stream.stream_quota_bytes) { cold.acknowledged().0 }
                else { cold.floor().0.saturating_add(limit).saturating_sub(1) });
        }
        self.authority().ok()?;
        let state = self.committed.as_ref()?;
        if !self.checkpoint_due(limit) {
            return Some(state.journal_floor.0.saturating_add(limit).saturating_sub(1));
        }
        if self.checkpoint_settled() && (self.capture_due(limit) || state.latest_checkpoint.as_ref()
            .is_some_and(|base| base.checkpoint.through >= state.journal_floor.0
                && self.trim_refusal(Lsn(base.checkpoint.through)).is_ok_and(|refusal| refusal.is_none())))
        {
            return Some(state.head.0);
        }
        next(state.head).ok().map(|head| head.0)
    }

    /// A parked residence can skip a maintenance wake when its next replay is bounded.
    pub async fn released_journal_within_checkpoint_bounds(&self, limit: u64) -> bool {
        let Some(state) = self.committed.as_ref() else { return false; };
        if state.released != Some(state.epoch) { return false; }
        let fits = |records, bytes: Option<u64>| records < limit && self.stream.stream_quota_bytes.is_none_or(|quota| {
            bytes.is_some_and(|bytes| bytes < quota.div_ceil(2))
        });
        if fits(state.retained_records(), state.retained_bytes()) {
            return true;
        }
        let Ok(Some(prefix)) = self.stream.retained_prefix().await else { return false; };
        let Some(mark) = prefix.replay else { return false; };
        if prefix.head != state.head || prefix.floor != state.journal_floor
            || !state.checkpoint_at(mark.at).is_ok_and(|base| {
                base.checkpoint.through == mark.through.0
                    && base.checkpoint.key_generation == state.generation
                    && !base.checkpoint.restore
            })
            || !self.trim_refusal(mark.through).is_ok_and(|refusal| refusal.is_some())
        {
            return false;
        }
        state.replay_charge_after(mark.through).is_some_and(|(records, bytes)| fits(records, Some(bytes)))
    }

    fn checkpoint_due(&self, limit: u64) -> bool {
        let state = self.state();
        state.retained_records() >= limit
            || self.writer.as_ref().is_some_and(|writer| writer.checkpoint_pressure)
            || self.stream.stream_quota_bytes.zip(state.retained_bytes())
                .is_some_and(|(quota, bytes)| bytes >= quota.div_ceil(2))
    }

    fn capture_due(&self, limit: u64) -> bool {
        let state = self.state();
        self.checkpoint_due(limit) && state.latest_checkpoint.as_ref()
            .filter(|base| base.checkpoint.key_generation == state.generation
                && base.checkpoint.through >= state.journal_floor.0)
            .is_none_or(|base| state.head.0.saturating_sub(base.checkpoint.through) >= limit.max(2)
                || self.stream.stream_quota_bytes.is_some_and(|quota| state.checkpoint_suffix_bytes >= quota.div_ceil(2)))
    }

    fn checkpoint_settled(&self) -> bool {
        let state = self.state();
        state.transactions.pending_erasure().is_none()
            && state.transactions.recover_pending().is_none()
            && self.require_destroyed_generation().is_ok()
    }

    fn journal_budget(&self) -> JournalBudget {
        let state = self.state();
        JournalBudget {
            byte_limit: self.stream.stream_quota_bytes,
            retained_bytes: state.retained_bytes(),
            retained_records: state.retained_records(),
        }
    }

    fn note_checkpoint_pressure(&mut self) {
        if let Some(writer) = &mut self.writer
            && !std::mem::replace(&mut writer.checkpoint_pressure, true)
        {
            self.applied.send_modify(|_| {});
        }
    }

    fn install_committed(&mut self, state: Committed) {
        let head = state.head.0;
        self.applied.send_if_modified(|applied| std::mem::replace(applied, head) != head);
        self.committed = Some(state);
        self.historical_retry_at = None;
        self.publish_exact_mirror();
    }

    /// The journal stream holding this database.
    pub fn journal_stream(&self) -> StreamId {
        self.stream.id
    }

    pub fn retained_floor(&self) -> Option<Lsn> {
        self.committed.as_ref().map(|state| if state.projected { state.journal_floor } else { state.floor })
            .or_else(|| self.cold_sql.as_ref().map(cold_sql::ColdWriter::floor))
    }

    pub async fn write_file(&mut self, data: &[u8]) -> Result<ObjectId> {
        self.refresh().await?;
        let lease = self.authority()?;
        self.require_armed_rotation()?;
        let generation = self.state().generation;
        let writer = self.writer.as_mut().ok_or_else(no_writer)?;
        let file = writer
            .objects
            .file(self.stream.kms.as_ref(), generation, data)
            .await?;
        file.put(self.store.as_ref()).await?;
        self.require_authority(lease)?;
        self.writer
            .as_mut()
            .ok_or_else(no_writer)?
            .uploaded
            .insert(file.id());
        Ok(file.id())
    }

    /// Checkpoints when the retained suffix reaches the count or byte threshold.
    /// Returns the checkpoint whose cut was trimmed, if any.
    pub async fn checkpoint_retained_suffix(&mut self, limit: u64) -> Result<Option<ObjectId>> {
        if let Some(manifest) = self.retry_checkpoint_trim(limit).await? {
            return Ok(Some(manifest));
        }
        let Some(capture) = self.capture_checkpoint(limit).await? else { return Ok(None) };
        let prepared = self.checkpoint_builder().build(capture).await?;
        self.announce_checkpoint(prepared).await.map(deferred::Announcement::manifest)
    }

    async fn retry_checkpoint_trim(&mut self, limit: u64) -> Result<Option<ObjectId>> {
        self.hydrate_cold_checkpoint_if_due(limit).await?;
        if self.authority().is_err() || !self.checkpoint_due(limit)
            || !self.state().records.iter().any(|record| {
                matches!(record, Record::Checkpoint(cut) if !cut.restore && cut.through >= self.state().journal_floor.0)
            })
        {
            return Ok(None);
        }
        self.refresh().await?;
        let Ok(lease) = self.authority() else { return Ok(None) };
        let state = self.state();
        if !self.checkpoint_due(limit) || !self.checkpoint_settled() {
            return Ok(None);
        }
        let mut selected = None;
        for (offset, record) in state.records.iter().enumerate() {
            let Record::Checkpoint(cut) = record else { continue };
            if cut.restore || cut.key_generation != state.generation || cut.through < state.journal_floor.0
                || selected.is_some_and(|(_, through, _): (_, Lsn, _)| through.0 >= cut.through)
                || self.trim_refusal(Lsn(cut.through))?.is_some()
            {
                continue;
            }
            selected = Some((Lsn(state.floor.0 + offset as u64), Lsn(cut.through), cut.manifest));
        }
        let Some((announced, through, manifest)) = selected else {
            if let Some(base) = state.latest_checkpoint.clone().filter(|base| {
                base.checkpoint.through >= state.journal_floor.0 && base.checkpoint.key_generation == state.generation
            }) {
                self.index_replay_checkpoint(lease, &base).await?;
            }
            return Ok(None);
        };
        let base = state.checkpoint_at(announced)?;
        Committed::verify_checkpoint_base(&self.stream, self.store.as_ref(), &base).await?;
        let retired = if state.store_purge_floor != 0 {
            state.checkpoint_manifests_through(through)
        } else {
            BTreeSet::new()
        };
        self.trim_committed_checkpoint(lease, announced, through).await?;
        if self.state().checkpointed_store_history_floor >= self.state().store_purge_floor
            && let Some(writer) = self.writer.as_mut()
        {
            writer.retired_store_checkpoints.extend(retired);
        }
        Ok(Some(manifest))
    }

    pub async fn checkpoint(&mut self, files: Vec<ObjectId>) -> Result<ObjectId> {
        Box::pin(async move {
        let mut timing = timing::Phases::start();
        self.refresh_with_projection(false).await?;
        timing.mark("refresh");
        let lease = self.authority()?;
        if self.state().transactions.pending_erasure().is_some() {
            return Err(erasure_pending());
        }
        self.require_destroyed_generation()?;
        if let Some(refusal) = self.trim_refusal(self.state().head)? {
            return Err(refusal);
        }
        let closure = self.reachability(lease).await?;
        timing.mark("reachability");
        let mut files = files;
        let portable_files = backup::portable_attachment_files(&self.stream, self.store.as_ref(), self.state().coordinates.origin).await?;
        for id in portable_files {
            if !files.contains(&id) {
                files.push(id);
            }
        }
        self.validate_files(&closure, &files)?;
        let store_history_floor = self.durable_transactions().index().store_history_floor();
        let manifest = Manifest {
            sql: None,
            recovery_base: None,
            files,
            pins: closure.pins().cloned().collect(),
            store_holds: self.state().store_holds.checkpoint(),
            journal_holds: self.state().holds.checkpoint(),
            payload: Committed::checkpoint_payload_in(
                self.durable_transactions(),
                lease.until,
                false,
                self.state().coordinates,
                self.state().store_purge_floor,
            )?,
        };
        timing.mark("payload");
        let through = self.state().head;
        let generation = self.state().generation;
        let writer = self.writer.as_mut().ok_or_else(no_writer)?;
        let image = writer
            .objects
            .manifest(self.stream.kms.as_ref(), generation, &manifest)
            .await?;
        timing.mark("seal");
        image.put(self.store.as_ref()).await?;
        self.stream.manifests.insert(image.manifest_summary(&manifest, Generation { database: self.options.database, number: generation })?);
        timing.mark("put");
        let checkpoint = Checkpoint {
            manifest: image.id(),
            through: through.0,
            key_generation: generation,
            restore: false,
            recovery_operation: None,
        };
        self.install_checkpoint(lease, checkpoint, lease.until, store_history_floor).await?;
        timing.mark("install");
        timing.report(self.options.database, manifest.payload.len(), through);
        Ok(image.id())
        }).await
    }

    pub async fn pin_checkpoint(
        &mut self,
        manifest: ObjectId,
        until: Option<Timestamp>,
    ) -> Result<Pin> {
        self.refresh().await?;
        let lease = self.authority()?;
        self.require_armed_rotation()?;
        let closure = self.reachability(lease).await?;
        if manifest.kind != ObjectKind::Manifest || !closure.contains(manifest) {
            return Err(Anomaly::incorrect(
                "rtdb/unreachable-manifest",
                "The manifest is outside committed reachability",
            ));
        }
        let state = self.state();
        let history_floor = state.transactions.index().store_history_floor();
        if history_floor != 0 && (state.checkpointed_store_history_floor < history_floor
            || state.base.as_ref().is_none_or(|base| base.checkpoint.manifest != manifest))
        {
            return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/cursor-expired",
                "The manifest has no retained store history coverage"));
        }
        pin::require_ordinary_pin(&read_manifest(self.store.as_ref(), self.stream.kms.as_ref(), manifest).await?)?;
        if until.is_some_and(|deadline| !self.before(deadline.0)) {
            return Err(Anomaly::incorrect(
                "rtdb/pin-expired",
                "The pin admission deadline has elapsed",
            ));
        }
        let pin = Pin {
            id: Uuid::new_v4(),
            manifest,
            until: until.map(|time| time.0),
        };
        self.append_control(lease, Record::Pin(pin.clone())).await?;
        Ok(pin)
    }

    pub async fn open_pin(&mut self, id: Uuid) -> Result<VerifiedManifest> {
        let (_, image) = self.open_pinned_manifest(id, true).await?;
        pin::require_ordinary_pin(&image)?;
        Ok(image)
    }

    async fn open_pinned_manifest(&mut self, id: Uuid, require_writer: bool) -> Result<(Pin, VerifiedManifest)> {
        Box::pin(async move {
        self.refresh_with_projection(false).await?;
        self.require_active()?;
        let state = self.state();
        let epoch = if require_writer { self.authority()?.epoch } else { state.epoch };
        let observed = state.head;
        let closure = state.reachability(&self.stream, self.store.as_ref(), epoch).await?;
        let pin = closure
            .pins()
            .find(|pin| pin.id == id && pin.until.is_none_or(|until| self.before(until)))
            .ok_or_else(|| {
                Anomaly::new(
                    AnomalyCategory::NotFound,
                    "rtdb/unknown-pin",
                    "The pin is unavailable",
                )
            })?;
        let image = read_manifest(self.store.as_ref(), self.stream.kms.as_ref(), pin.manifest).await?;
        if !require_writer {
            self.refresh().await?;
            self.require_active()?;
            let state = self.state();
            if state.head != observed
                && !state.reachability(&self.stream, self.store.as_ref(), state.epoch)
                    .await?.pins().any(|current| current == pin)
            {
                return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/unknown-pin", "The exact export pin was withdrawn"));
            }
            self.check_generation(image.generation.number).await?;
        }
        if pin.until.is_some_and(|until| !self.before(until)) {
            return Err(Anomaly::new(
                AnomalyCategory::NotFound,
                "rtdb/unknown-pin",
                "The pin is unavailable",
            ));
        }
        Ok((pin.clone(), image))
        }).await
    }

    pub async fn release_pin(&mut self, id: Uuid) -> Result<()> {
        self.refresh().await?;
        let lease = self.authority()?;
        let closure = self.reachability(lease).await?;
        if let Some(pin) = closure.pins().find(|pin| pin.id == id) {
            pin::require_ordinary_pin(&read_manifest(self.store.as_ref(), self.stream.kms.as_ref(), pin.manifest).await?)?;
            self.require_authority(lease)?;
            self.append_control(lease, Record::Unpin { id }).await?;
        }
        Ok(())
    }

    pub async fn collect(&mut self) -> Result<usize> {
        self.refresh_with_projection(false).await?;
        let lease = self.authority()?;
        self.require_destroyed_generation()?;
        let closure = self.reachability(lease).await?;
        let prefix =
            ObjectKey::new(format!("db/{}", self.options.database)).map_err(Anomaly::from)?;
        let listing = self
            .store
            .list(Some(&prefix))
            .await
            .map_err(Anomaly::from)?;
        let plan = closure.plan_gc(listing.iter().map(|object| &object.key));
        self.require_authority(lease)?;
        plan.execute(self.store.as_ref()).await
    }

    fn validate_files(&self, closure: &Reachability, files: &[ObjectId]) -> Result<()> {
        closure.validate_publication(files.iter().copied())?;
        let writer = self.writer.as_ref().ok_or_else(no_writer)?;
        if files.iter().any(|id| {
            id.kind != ObjectKind::File
                || (id.epoch == writer.lease.epoch.0 && !writer.uploaded.contains(id))
        }) {
            return Err(Anomaly::incorrect(
                "rtdb/unpublished-file",
                "The checkpoint references an unpublished file",
            ));
        }
        Ok(())
    }

    async fn reachability(&self, lease: Lease) -> Result<Reachability> {
        let state = self.state();
        if state.projected {
            let history = IoRegion::in_class(IoClass::Replay,
                Committed::read_through(&self.stream, self.store.as_ref(), state.head, None),
            ).await.map_err(ReplayError::anomaly)?;
            return history.reachability(&self.stream, self.store.as_ref(), lease.epoch).await;
        }
        state.reachability(&self.stream, self.store.as_ref(), lease.epoch).await
    }

    async fn install_checkpoint(
        &mut self,
        lease: Lease,
        checkpoint: Checkpoint,
        until: i64,
        store_history_floor: u64,
    ) -> Result<()> {
        Box::pin(async move {
            let through = Lsn(checkpoint.through);
            if let Some(refusal) = self.trim_refusal(through)? {
                return Err(refusal);
            }
            let announced = self.append_checkpoint(lease, checkpoint).await?;
            self.finish_checkpoint(lease, announced, until, store_history_floor).await
        }).await
    }

    async fn append_checkpoint(&mut self, lease: Lease, checkpoint: Checkpoint) -> Result<Lsn> {
        let write = self.reserve_control(lease, checkpoint.key_generation, Record::Checkpoint(checkpoint))?;
        let announced = write.at;
        self.commit_one(lease, write).await?;
        #[cfg(feature = "dst")]
        self.checkpoint_boundary("checkpoint.committed").await?;
        Ok(announced)
    }

    async fn index_replay_checkpoint(&mut self, lease: Lease, base: &ReplayBase) -> Result<()> {
        if self.stream.history.is_none() || self.writer.as_ref().and_then(|writer| writer.replay_bookmark)
            .is_some_and(|announced| announced >= base.announced)
        {
            return Ok(());
        }
        replay_protection::checkpoint(self.store.as_ref(), self.stream.kms.as_ref(), &base.checkpoint).await?;
        let proof = self.stream.certify_checkpoint(base, self.state().head).await?;
        self.require_authority(lease)?;
        self.stream.mark_replay(lease.epoch, proof).await.map_err(|error| self.mutation_failed(error))?;
        self.writer.as_mut().expect("authority checked").replay_bookmark = Some(base.announced);
        Ok(())
    }

    /// Trims through the announced checkpoint and keeps the applied state over
    /// the new floor when it still covers the same checkpoint.
    async fn finish_checkpoint(
        &mut self, lease: Lease, announced: Lsn, until: i64, store_history_floor: u64,
    ) -> Result<()> {
        let base = self.state().checkpoint_at(announced)?;
        let retired = if store_history_floor != 0 && self.state().store_purge_floor != 0 {
            self.state().checkpoint_manifests_through(Lsn(base.checkpoint.through))
        } else {
            BTreeSet::new()
        };
        let base = self.trim_checkpoint(lease, base).await?;
        if let Some(writer) = self.writer.as_mut() {
            writer.retired_store_checkpoints.extend(retired);
        }
        if let Some(state) = self.committed.as_mut()
            && base.checkpoint.through >= state.floor.0
            && base.announced == announced
        {
            state.adopt_checkpoint(base, until, lease.epoch, store_history_floor);
        }
        self.refresh().await
    }

    async fn trim_committed_checkpoint(
        &mut self,
        lease: Lease,
        announced: Lsn,
        through: Lsn,
    ) -> Result<()> {
        let base = self.state().checkpoint_at(announced)?;
        if base.checkpoint.through != through.0 {
            return Err(Anomaly::fault(
                "rtdb/checkpoint-trim-proof",
                "The checkpoint announces a different trim position",
            ));
        }
        self.trim_checkpoint(lease, base).await?;
        self.refresh().await
    }

    async fn trim_checkpoint(&mut self, lease: Lease, base: ReplayBase) -> Result<ReplayBase> {
        self.require_authority(lease)?;
        let base = self.state().trim_base(base)?;
        if let Some(refusal) = self.trim_refusal(Lsn(base.checkpoint.through))? {
            return Err(refusal);
        }
        replay_protection::checkpoint(self.store.as_ref(), self.stream.kms.as_ref(), &base.checkpoint).await?;
        let checkpoint = self.stream.certify_checkpoint(&base, self.state().head).await?;
        self.require_authority(lease)?;
        let trace_payload = checkpoint.trace_payload;
        #[cfg(feature = "dst")]
        self.checkpoint_boundary("checkpoint.trim").await?;
        #[cfg(feature = "dst")]
        if let Some(gate) = &self.checkpoint_trim_gate {
            gate.pause_if_armed().await;
        }
        self.stream
            .trim(lease.epoch, checkpoint)
            .await
            .map_err(|error| self.mutation_failed(error))?;
        #[cfg(feature = "dst")]
        self.checkpoint_boundary("checkpoint.trimmed").await?;
        if let Some(digest) = trace_payload && let Some(store_position) = self.state().checkpoint_store_position(&base) {
            CheckpointTrace {
                stream: &self.stream, base: &base, epoch: lease.epoch, floor: Lsn(base.checkpoint.through + 1),
                through: self.state().head, store_position, digest,
            }.record("checkpoint_certified", None);
        }
        if let Some(writer) = self.writer.as_mut() {
            writer.checkpoint_pressure = false;
        }
        Ok(base)
    }

    async fn append(&mut self, lease: Lease, record: Record) -> Result<Option<Receipt>> {
        if self.writer.as_ref().is_some_and(|writer| writer.restore_operation.is_some()) {
            return Err(no_writer());
        }
        let at = next(self.state().head)?;
        let entry = Entry {
            epoch: lease.epoch,
            generation: self.state().generation,
            record,
        };
        let bytes = self.stream.encode(at, &entry).await?;
        let tail: [u8; 32] = Sha256::digest(&bytes).into();
        let charge = retained_charge(bytes.len(), false);
        self.require_authority(lease)?;
        self.journal_budget().admit(1, charge, JournalAppend::Settlement)?;
        let clock = Arc::clone(&self.clock);
        let drift_micros = self.options.drift_micros;
        let permit = match self.stream.append(lease.epoch, vec![(at, bytes)], || {
            clock().0.saturating_add(drift_micros) < lease.until
        }).await {
            Ok(ack) if ack.value == at => ack.permit,
            Ok(_) => {
                self.writer = None;
                self.committed = None;
                self.clear_exact_mirror();
                return Err(Anomaly::fault(
                    "rtdb/journal-position",
                    "The append acknowledged a different position",
                ));
            }
            Err(error) => return Err(self.mutation_failed(error)),
        };
        if rtdb_types::dst_trace::enabled()
            && let Some((original_position, outcome)) = terminal_outcome(&entry.record)
        {
            rtdb_types::dst_trace::record("journal_terminal", || serde_json::json!({
                "stream_id": format!("{:032x}", self.stream.id.0), "epoch": lease.epoch.0,
                "position": at.0, "payload_sha256": rtdb_types::dst_trace::hex(&tail),
                "original_position": original_position, "outcome": outcome,
            }));
        }
        let mut state = self
            .committed
            .take()
            .expect("append requires a recovered prefix");
        let receipt = match state.apply(at, entry, charge) {
            Ok(receipt) => receipt,
            Err(error) => {
                self.writer = None;
                return Err(error);
            }
        };
        state.read_back(tail);
        self.install_committed(state);
        self.require_authority(lease)?;
        if let Some(permit) = permit
            && let Err(error) = permit.check()
        {
            self.withdraw_writer();
            return Err(error);
        }
        Ok(receipt)
    }

    /// Attempts an ordered lease release and withdraws this process's writer ownership.
    /// Call before closing the database's storage.
    pub async fn shutdown_writer(&mut self) -> Result<()> {
        self.shutdown_writer_inner(None).await.map(drop)
    }

    async fn shutdown_writer_inner(&mut self, hold: Option<[u8; 16]>) -> Result<Option<ReleasedHolding>> {
        if self.stream.ordered_writer_grants && hold.is_some() {
            return Err(no_writer());
        }
        if let Some(writer) = self.writer.as_ref().filter(|writer| writer.restore_operation.is_some()) {
            if hold.is_some() { return Err(no_writer()); }
            let epoch = writer.lease.epoch;
            self.release_finished_proposer(epoch, self.state().head).await;
            self.withdraw_writer();
            return Ok(None);
        }
        if let Some(lease) = self.cold_sql.as_ref().map(|cold| cold.lease) {
            let result = match hold {
                Some(id) => self.release_cold_holding(lease, id).await.map(Some),
                None if self.before(lease.until) => self.release_cold_writer(lease).await.map(|()| None),
                None => Ok(None),
            };
            self.candidate = None;
            self.withdraw_writer();
            return result;
        }
        let result = async {
            self.hydrate_cold_sql().await?;
            let previous = match hold {
                Some(hold) => self.previous_holding_release(hold).await?,
                None => None,
            };
            let lease = match self.authority() {
                Ok(lease) => lease,
                Err(_) if hold.is_none() || previous.is_some() => return Ok(previous),
                Err(error) => return Err(error),
            };
            self.refuse_pending(lease).await?;
            self.finish_pending_erasure().await?;
            if let Some(hold) = hold.filter(|_| previous.is_none()) {
                return self.append_holding_release(lease, hold).await.map(Some);
            }
            self.append_writer_release(lease).await?;
            Ok(previous)
        }.await;
        self.candidate = None;
        self.withdraw_writer();
        result
    }

    async fn append_writer_release(&mut self, lease: Lease) -> Result<()> {
        if self.stream.ordered_writer_grants {
            return self.release_ordered_writer(lease).await;
        }
        self.append_control(lease, Record::WriterRelease { lease_until: lease.until }).await?;
        self.release_finished_proposer(lease.epoch, self.state().head).await;
        Ok(())
    }

    async fn release_finished_proposer(&self, epoch: Epoch, through: Lsn) {
        if let Some(history) = &self.stream.history {
            history.release_finished_writer(self.stream.id, epoch, through).await;
        }
    }

    async fn append_control(&mut self, lease: Lease, record: Record) -> Result<()> {
        self.append_control_in_generation(lease, self.state().generation, record)
            .await
    }

    async fn append_control_in_generation(
        &mut self,
        lease: Lease,
        generation: u64,
        record: Record,
    ) -> Result<()> {
        Box::pin(async move {
        let write = self.reserve_control(lease, generation, record)?;
        self.commit_one(lease, write).await?;
        Ok(())
        }).await
    }

    fn reserve_control(&mut self, lease: Lease, generation: u64, record: Record) -> Result<Append> {
        self.authority()?;
        let coordinates = self.state().coordinates;
        let at = coordinates.lsn(self
            .writer
            .as_mut()
            .ok_or_else(no_writer)?
            .pipeline
            .reserve()?)?;
        Ok(Append {
            at,
            admit_before: None,
            entry: Entry {
                epoch: lease.epoch,
                generation,
                record,
            },
        })
    }

    fn mutation_failed(&mut self, error: JournalError) -> Anomaly {
        match error {
            JournalError::Fenced { current } => {
                self.note_competing_seal(current);
                self.withdraw_writer();
            }
            JournalError::Conflict { .. } | JournalError::Unavailable | JournalError::Deleted => {
                self.withdraw_writer();
            }
            _ => {}
        }
        journal_error(error)
    }

    async fn refresh(&mut self) -> Result<()> {
        let project = self.writer.is_some() || self.assigned_follower.strong_count() != 0;
        self.refresh_with_projection(project).await
    }

    async fn refresh_projection(&mut self) -> Result<()> {
        self.refresh_with_projection(true).await
    }

    async fn refresh_with_projection(&mut self, project: bool) -> Result<()> {
        Box::pin(async move {
        if self.cold_sql.is_some() {
            self.hydrate_cold_sql().await?;
            return Ok(());
        }
        if let Some(writer) = &self.writer
            && !self.before(writer.lease.until)
        {
            tracing::debug!(database = %self.options.database, epoch = ?writer.lease.epoch,
                until_micros = writer.lease.until, upper_micros = self.upper(),
                "Journal writer lease elapsed before replay");
            self.withdraw_writer();
        }
        self.replay(None, project).await?;
        if self.writer.is_some() && self.state().projected && self.state().retained_bytes().is_none() {
            self.replay(None, false).await?;
        }
        if self.writer.as_ref().is_some_and(|writer| {
            self.state().retired.is_some() || self.state().epoch > writer.lease.epoch || self.state().released == Some(writer.lease.epoch)
                || !self.before(writer.lease.until)
        }) {
            self.withdraw_writer();
        }
        Ok(())
        }).await
    }

    /// Reports whether a full-state operation needs the write pipeline to recover first.
    pub fn needs_cold_recovery(&self) -> bool { self.cold_sql.is_some() }

    async fn hydrate_cold_sql(&mut self) -> Result<()> {
        let Some(cold) = &self.cold_sql else { return Ok(()); };
        if cold.is_recovering() { return Err(no_writer()); }
        let lease = cold.lease;
        let expected = cold.acknowledged();
        let end = self.stream.head().await?;
        if end < expected { return Err(self.fail_regressed(crate::journal::journal_head_regressed(end, expected))); }
        self.catch_up(end).await?;
        if end == expected && self.before(lease.until) && self.state().lease == Some((lease.epoch, lease.until))
            && self.state().epoch == lease.epoch && self.state().retired.is_none()
        {
            self.confirm_cold_sql().await?;
            self.open_writer(lease)?;
        }
        self.cold_sql = None;
        Ok(())
    }

    async fn catch_up(&mut self, end: Lsn) -> Result<()> {
        self.replay(Some(end), true).await
    }

    async fn replay(&mut self, end: Option<Lsn>, project: bool) -> Result<()> {
        Box::pin(async move {
        let protected = self.store.protects_replay();
        if protected { self.stream.require_protected_journal().await?; }
        if let Some(regressed) = &self.regressed {
            return Err(regressed.clone());
        }
        if end.is_none()
            && self.writer.as_ref().is_some_and(|writer| !writer.recovering)
            && let Some(state) = &self.committed
        {
            match IoRegion::in_class(IoClass::Foreground, state.verify_unchanged_head(&self.stream)).await {
                Ok(true) => return Ok(()),
                Ok(false) => (),
                Err(error) if error.code == "rtdb/journal-regressed" => return Err(self.fail_regressed(error)),
                Err(error) => return Err(error),
            }
        }
        let previous = self.committed.take();
        let (previous, projection) = if !project && previous.as_ref().is_some_and(|state| state.projected) {
            (None, previous)
        } else {
            (previous, None)
        };
        // A cancelled replay drops the prefix and its writer together.
        let writer = self.writer.take();
        let class = if projection.is_none() && writer.as_ref().is_some_and(|writer| !writer.recovering) {
            IoClass::Foreground
        } else {
            IoClass::Replay
        };
        let replay = async {
            match end {
                Some(end) => Committed::read_through(&self.stream, self.store.as_ref(), end, previous).await,
                None => Committed::read_head(&self.stream, self.store.as_ref(), previous, project).await,
            }
        };
        let result = IoRegion::in_class(class, replay).await;
        self.writer = writer;
        let replayed = match result {
            Ok(replayed) => replayed,
            Err(ReplayError::Failed { error, .. }) if projection.is_some() => {
                self.committed = projection;
                self.publish_exact_mirror();
                return Err(error);
            }
            Err(ReplayError::Failed { error, .. }) if protected => {
                self.withdraw_writer();
                return Err(error);
            }
            Err(error) => return Err(self.keep_replayed(error)),
        };
        if let Some(previous) = projection && replayed.head < previous.head {
            return Err(self.fail_regressed(journal_head_regressed(replayed.head, previous.head)));
        }
        self.install_committed(replayed);
        Ok(())
        }).await
    }

    fn keep_replayed(&mut self, error: ReplayError) -> Anomaly {
        match error {
            ReplayError::Failed { error, resume } => {
                self.committed = resume.map(|resume| *resume);
                self.publish_exact_mirror();
                if self.committed.is_none() {
                    self.withdraw_writer();
                }
                error
            }
            ReplayError::Regressed(error) => self.fail_regressed(error),
        }
    }

    /// Records that the journal moved backwards, withdraws the writer and
    /// returns the fault. The fault is sticky.
    fn fail_regressed(&mut self, error: Anomaly) -> Anomaly {
        tracing::error!(database = %self.options.database, code = %error.code,
            "{}", error.message.as_deref().unwrap_or(""));
        self.withdraw_writer();
        self.regressed = Some(error.clone());
        error
    }

    fn state(&self) -> &Committed {
        self.committed
            .as_ref()
            .expect("operation requires a recovered prefix")
    }

    fn durable_transactions(&self) -> &TransactState {
        let replay = &self.state().transactions;
        self.writer
            .as_ref()
            .map(|writer| writer.pipeline.durable())
            .filter(|durable| durable.index().head() == replay.index().head())
            .unwrap_or(replay)
    }

    #[track_caller]
    fn authority(&self) -> Result<Lease> {
        self.require_active()?;
        if let Some(writer) = self
            .writer
            .as_ref()
            .filter(|writer| !writer.recovering && self.before(writer.lease.until))
        {
            return Ok(writer.lease);
        }
        tracing::debug!(database = %self.options.database, caller = %std::panic::Location::caller(),
            local_epoch = ?self.writer.as_ref().map(|writer| writer.lease.epoch),
            journal_epoch = ?self.committed.as_ref().map(|state| state.epoch),
            until_micros = self.writer.as_ref().map(|writer| writer.lease.until),
            recovering = self.writer.as_ref().is_some_and(|writer| writer.recovering),
            upper_micros = self.upper(), "Journal writer refused authority");
        Err(no_writer())
    }

    fn require_active(&self) -> Result<()> {
        if self.committed.as_ref().is_some_and(|state| state.retired.is_some()) {
            return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/deployment-retired", "The deployment has permanently closed admission"));
        }
        Ok(())
    }

    fn require_authority(&mut self, lease: Lease) -> Result<()> {
        if !self.before(lease.until) {
            tracing::debug!(database = %self.options.database, epoch = ?lease.epoch,
                until_micros = lease.until, upper_micros = self.upper(),
                "Journal writer lease elapsed during an admitted operation");
            self.withdraw_writer();
            return Err(no_writer());
        }
        Ok(())
    }

    fn lease_end(&self) -> i64 {
        (self.clock)().0.saturating_add(self.options.lease_micros)
    }

    fn upper(&self) -> i64 {
        (self.clock)().0.saturating_add(self.options.drift_micros)
    }

    fn lower(&self) -> i64 {
        (self.clock)().0.saturating_sub(self.options.drift_micros)
    }

    /// The writer clock lease (T7): a writer samples only while its clock plus
    /// the drift bound is before its durable lease end, so every sample it
    /// issues lies below `until`.
    fn before(&self, deadline: i64) -> bool {
        self.upper() < deadline
    }

    /// A successor writer (or one restored from the lineage's lease) starts
    /// only once its clock passes the predecessor's lease end plus the drift
    /// bound. It waits once, at takeover, on the lease alone: never on the
    /// last stamp, which would make the wait depend on hidden commits, and
    /// never per append. A sample at or below the head's time is still
    /// smoothed one tick past it, as XTDB smooths system time.
    fn observed_lapse(&self) -> bool {
        self.state()
            .lease
            .is_none_or(|(_, until)| self.observed_deadline(until))
    }

    fn observed_deadline(&self, until: i64) -> bool {
        (self.clock)().0 > until.saturating_add(self.options.drift_micros)
    }
}

fn terminal_outcome(record: &Record) -> Option<(u64, &'static str)> {
    match record {
        Record::Settle { tx_lsn } => Some((*tx_lsn, "settled")),
        Record::Refuse { tx_lsn } => Some((*tx_lsn, "refused")),
        _ => None,
    }
}

fn envelope(record: TransactionRecord, coordinates: JournalCoordinates) -> Result<Record> {
    Ok(match record {
        TransactionRecord::Tx(_) => Record::Tx {
            payload: record.encode()?.to_vec(),
            objects: Vec::new(),
        },
        TransactionRecord::Settle { tx_lsn } => Record::Settle { tx_lsn: coordinates.lsn(tx_lsn)?.0 },
        TransactionRecord::Refuse { tx_lsn } => Record::Refuse { tx_lsn: coordinates.lsn(tx_lsn)?.0 },
    })
}

fn store_watch_checkpoint_busy() -> Anomaly {
    Anomaly::new(AnomalyCategory::Busy, "rtdb.store/watch-checkpoint",
        "An exact Store watch still retains the ordered change suffix")
}

fn no_writer() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb/no-writer",
        "This node has no active writer lease",
    ).with_kind(rtdb_types::AnomalyKind::NoWriter)
}

fn follower_unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/follower-unavailable", "An exclusive local Multi follower is required")
}

fn write_erases(write: &Append) -> Result<bool> {
    let Record::Tx { payload, .. } = &write.entry.record else {
        return Err(missing_receipt());
    };
    let TransactionRecord::Tx(tx) = TransactionRecord::decode(payload)? else {
        return Err(missing_receipt());
    };
    Ok(tx.effects().iter().any(|effect| matches!(effect, BranchEffect::Erase { .. })))
}

fn erasure_pending() -> Anomaly {
    Anomaly::new(AnomalyCategory::Busy, "rtdb/erasure-pending", "The erase receipt is waiting for durable key retirement")
}

fn missing_receipt() -> Anomaly {
    Anomaly::fault(
        "rtdb/missing-receipt",
        "The committed transaction did not produce a receipt",
    )
}

#[cfg(test)]
mod tests;
