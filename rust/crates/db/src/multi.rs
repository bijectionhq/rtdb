use std::{collections::BTreeSet, net::IpAddr, sync::{Arc, Weak}, time::Duration};

use rtdb_crypt::{Generation, Kms, tokens::TokenAuthority};
use rtdb_format::journal::Record;
use rtdb_index::{
    catalog::pressure::{Limits, UnannouncedBudget},
    head::{Cut, HeadState},
    store::{KeyRange, StoreWriterHandoff},
};
use rtdb_lineage::{ApplicationStream, HandoffFence, SignedApplicationCut};
use rtdb_storage::{IoClass, IoRegion};
use rtdb_stream_journal::{Epoch, Genesis, Journal, JournalError, Lsn, RetainedPrefix, StreamId};
use rtdb_store::{ObjectStore, StoredTokenKeys};
use rtdb_tx::transact::{
    Decision, Erasure, Frame, Receipt, ScopedTransact, Transact, TransactPipeline, TransactState,
    TransactionRecord,
};
use rtdb_types::{Anomaly, AnomalyCategory, MemoryBudget, Result, Timestamp, kernel::Pos, rtdb_v1::Basis};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    journal::{Entry, Stream, journal_error, journal_head_regressed, next, retained_charge},
    placement::WriterAssignment,
    replay::{Catalogs, Committed, JournalCoordinates, ReplayError},
};

mod ordered_writer;
mod flush;
mod handoff;
pub(crate) mod hold;
mod keeper_clock;
mod pipeline;
mod read_fence;
mod rotation;
mod replay_protection;
mod retirement;
mod store_floor;
pub(crate) mod store_hold;
mod timed_store;
pub use flush::Parked;
use flush::FlushCut;
pub use handoff::ReleasedHolding;
pub use keeper_clock::{KeeperClock, KeeperTime};
pub use pipeline::WritePipeline;
use pipeline::{Append, AttemptError, Planned, receipt_for};
use rotation::ArmedRotation;
pub use rotation::RotationReceipt;
pub use retirement::{DeploymentRetirement, RetirementReadback};
pub use store_hold::{StoreReadTurn, StoreVersionHold, StoreVersionHoldKey, StoreVersionHoldReply, StoreVersionHoldRequest};
pub use timed_store::{TimedStoreAppend, TimedStoreAuthorizer, TimedStoreCommitment, TimedStoreReceipt};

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
    head: HeadState,
    generation: u64,
    committed_head: u64,
}

/// Passive snapshot returned by `ExactQuorumMirror::probe`.
pub struct ExactMirrorView {
    pub head: HeadState,
    pub generation: u64,
    pub committed_head: u64,
    pub probe: ExactQuorumHeadProbe,
}

/// Monitor Object mirroring the latest verified `HeadState` for lock-free
/// exact and unchanged-head probes without contending on `MultiDatabase`.
#[derive(Clone)]
pub struct ExactQuorumMirror {
    stream: Stream,
    snapshot: Arc<std::sync::RwLock<Option<VerifiedExactState>>>,
}

impl ExactQuorumMirror {
    pub fn probe(&self, basis: Basis) -> Option<ExactMirrorView> {
        let guard = self.snapshot.read().unwrap_or_else(|e| e.into_inner());
        let state = guard.as_ref()?;
        if basis.incarnation() != state.incarnation || basis > state.head.cut().basis {
            return None;
        }
        Some(ExactMirrorView {
            head: state.head.clone(),
            generation: state.generation,
            committed_head: state.committed_head,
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
    /// The bounds of this database's holder memory (bounded-holder-cutover §1).
    pub limits: Limits,
    /// The caps on the fold metadata's maps.
    pub fold_meta_limits: rtdb_index::fold_meta::FoldMetaLimits,
    /// The oldest a live batch may grow before a flush cut writes it out.
    pub flush_max_age: Duration,
    /// This database's share of node `cache_bytes`, for its catalog pages.
    pub cache_bytes: u64,
    /// The node budget the flush, the prefetched read sets and the page cache charge.
    pub memory: Arc<MemoryBudget>,
    /// The node buffer pool prefetch reads catalog files through.
    pub buffers: Arc<rtdb_storage::cache::BufferPool>,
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
}

const HISTORICAL_RETRY_MICROS: i64 = 100_000;

#[derive(Clone, Copy)]
enum JournalAppend {
    Transaction,
    Control,
    Settlement,
    Flush,
    EstablishLease,
}

impl JournalAppend {
    fn limit(self, total: u64, reserve: u64) -> u64 {
        match self {
            Self::Transaction => total - total / 4,
            Self::Control => total - 3 * reserve,
            Self::Settlement => total - 2 * reserve,
            Self::Flush => total - reserve,
            Self::EstablishLease => total,
        }
    }
}

impl JournalBudget {
    fn admit(self, bytes: u64, append: JournalAppend) -> Result<()> {
        let exceeds_bytes = self.byte_limit.is_some_and(|total| {
            let limit = append.limit(total, (total / 16).min(4_096));
            let retained = self.retained_bytes.unwrap_or_else(|| match append {
                JournalAppend::Transaction => total,
                _ => 0,
            });
            bytes > limit.saturating_sub(retained)
        });
        if exceeds_bytes {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/journal-flush-pressure",
                "The retained journal needs a flush cut before accepting another append"));
        }
        Ok(())
    }
}

struct Writer {
    lease: Lease,
    pipeline: TransactPipeline,
    /// The writer is its journal's sequencer: every record it appends reserves its `Lsn` here.
    next: Lsn,
    acknowledged: Lsn,
    recovering: bool,
    flush_pressure: bool,
    rotation: Option<ArmedRotation>,
}

impl Writer {
    /// Reserves the next journal position for a record that is not a decision (`Lease`, `Pin`, …).
    fn reserve(&mut self) -> Result<Lsn> {
        let at = self.next;
        self.next = next(at)?;
        Ok(at)
    }

    /// The positions a decision takes from the next journal position, with its terminal record's
    /// directly after it for a timed write.
    /// The journal is dense, so these are taken only once the decision appends ([`Self::took`]).
    fn frame(&self, coordinates: JournalCoordinates, timed: bool) -> Result<Frame> {
        let position = coordinates.position(self.next)?;
        if timed { Frame::timed(position) } else { Ok(Frame::at(position)) }
    }

    /// Takes `frame`'s positions if `decision` appends at them.
    fn took(&mut self, coordinates: JournalCoordinates, frame: Frame, decision: &Decision) -> Result<()> {
        if let Decision::Append { position, .. } = decision {
            if *position != frame.position {
                return Err(Anomaly::fault("rtdb/transaction-order", "A decision appends at the position it was given"));
            }
            self.next = next(coordinates.lsn(frame.terminal.unwrap_or(frame.position))?)?;
        }
        Ok(())
    }
}

/// One serialized database residence. The owner drives ticks and serving calls.

pub struct MultiDatabase {
    options: MultiOptions,
    stream: Stream,
    store: Arc<dyn ObjectStore>,
    clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    keeper_clock: Option<Arc<dyn keeper_clock::KeeperClock>>,
    token_keys: Arc<StoredTokenKeys>,
    tokens: TokenAuthority,
    row_custody: bool,
    catalogs: Catalogs,
    flush_cut: FlushCut,
    /// The unannounced bytes admitted and not yet absorbed into a flush (§2.1).
    unannounced: Arc<UnannouncedBudget>,
    /// Set while `park` runs: admission refuses new batches.
    parking: bool,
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
        let catalogs = Catalogs {
            store: Arc::clone(&store), cache: flush::page_cache(options.cache_bytes), memory: Arc::clone(&options.memory),
            fold_meta_limits: options.fold_meta_limits,
        };
        let flush_cut = FlushCut::new(&options.limits, options.flush_max_age, Arc::clone(&store), Arc::clone(&options.memory));
        let unannounced = UnannouncedBudget::new(options.limits)?;
        Ok(Self {
            stream: Stream::new(options.database, options.stream, journal, kms),
            options,
            store,
            clock,
            keeper_clock: None,
            token_keys,
            tokens,
            row_custody: false,
            catalogs,
            flush_cut,
            unannounced,
            parking: false,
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

    /// Replays through `through` and reports the retained journal bytes the residence now funds.
    pub async fn verify_replay_through(&mut self, through: Lsn) -> Result<Option<u64>> {
        self.catch_up(through).await?;
        self.require_active()?;
        Ok(self.state().retained_bytes())
    }

    /// Bounds the retained journal funded by this residence before installing its catalog root or replaying its suffix.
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

    pub fn with_handoff_fence(mut self, fence: HandoffFence, startup_only: bool) -> Self {
        self.handoff_fence = Some(fence);
        self.startup_only = startup_only;
        self
    }

    pub fn incarnation(&self) -> [u8; 16] {
        *self.options.database.as_bytes()
    }

    pub fn role(&self) -> Role {
        self.writer
            .as_ref()
            .filter(|writer| !writer.recovering && self.before(writer.lease.until))
            .map_or(Role::Follower, |writer| Role::Writer(writer.lease.epoch))
    }

    pub async fn tick(&mut self, assignment: &dyn WriterAssignment) -> Result<Role> {
        Box::pin(async move {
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
        self.recover_writer().await?;
        if let Err(error) = self.refresh().await {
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
            self.flush_as(lease, flush::Trigger::Policy).await?;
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
            Committed::read_historical(&self.stream, &self.catalogs, &cut, previous)).await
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
        let previous = previous.filter(|_| !protected);
        let replayed = IoRegion::in_class(IoClass::Replay,
            Committed::read_published(&self.stream, &self.catalogs, published, previous)).await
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
            let observed = replay_protection::decision::RetainedCut {
                head: replayed.head.0,
                floor: replayed.journal_floor.0,
                checkpoint: replayed.root.as_ref().map(|root| root.at.0),
            };
            if !replay_protection::decision::admits_publication(admission, observed) {
                return Err(journal_error(JournalError::Unavailable));
            }
        }
        Ok(())
    }

    async fn promote(&mut self) -> Result<()> {
        Box::pin(async move {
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
        if (!handed_off && !self.observed_lapse()) || !self.before(attempt.until) {
            return Ok(());
        }
        self.candidate = None;
        self.last_allocated = attempt.epoch;
        self.refuse_pending(attempt).await?;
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
            pipeline: self.new_pipeline()?,
            next: next(self.state().head)?,
            acknowledged: self.state().head,
            recovering: false,
            flush_pressure: false,
            rotation: None,
        });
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
        Ok(self.durable_lookup(BTreeSet::new(), |state, set| state.original_custody_receipt(set, key, None, basis)).await?.0)
    }

    pub async fn store_writer_handoff_receipt(&mut self, handoff: StoreWriterHandoff) -> Result<Receipt> {
        self.confirm_linearizable().await?;
        self.require_active()?;
        Ok(self.durable_lookup(BTreeSet::new(), |state, set| state.store_writer_handoff_receipt(set, handoff)).await?.0)
    }

    pub async fn original_writer_receipt(&mut self, key: &[u8], basis: Basis) -> Result<Receipt> {
        self.refresh().await?;
        self.require_active()?;
        Ok(self.durable_lookup(BTreeSet::new(), |state, set| state.original_writer_receipt(set, key, None, basis)).await?.0)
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
        let receipt = self.current_tx_status(key, scope).await?;
        if receipt.erasure == Some(Erasure::Pending) {
            return Err(erasure_pending());
        }
        self.project_receipt(receipt, scope)
    }

    /// A writer answers through its pipeline, which reports a key it is still deciding as pending.
    pub(crate) async fn current_tx_status(&self, key: &[u8], scope: Option<ScopedTransact<'_>>) -> Result<Receipt> {
        let namespace = scope.map(|scope| scope.receipt_namespace);
        let first = BTreeSet::from([TransactState::receipt_read_key(key, namespace)]);
        let writer = self.writer.as_ref().filter(|writer| !writer.recovering);
        Ok(self.durable_lookup(first, |state, set| match writer {
            Some(writer) => writer.pipeline.tx_status(set, key, namespace),
            None => state.tx_status(set, key, namespace),
        }).await?.0)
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

    /// The applied head: the live index over the current catalog, and the fold metadata.
    /// A cheap clone, read without refreshing; call `head_at` or `watch_applied` for freshness.
    pub fn head(&self) -> HeadState {
        match &self.committed {
            Some(_) => self.durable_transactions().head().clone(),
            None => crate::head::empty(self.options.database, &self.catalogs),
        }
    }

    /// The head as of `at` (§2.8): the current catalog under the system-time cap of `at`, after replaying at least to its basis.
    pub async fn head_at(&mut self, at: Cut) -> Result<HeadState> {
        if at.basis.incarnation() != self.incarnation() {
            return Err(Anomaly::incorrect("rtdb/foreign-basis", "The basis belongs to another database incarnation"));
        }
        self.refresh().await?;
        self.require_active()?;
        let head = self.durable_transactions().head();
        if at.basis > head.cut().basis {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/change-basis-ahead",
                "The requested basis has not applied"));
        }
        Ok(HeadState {
            snapshot: head.snapshot.clone().with_system_time_cap(Some(at.system_time))?,
            catalog: Arc::clone(&head.catalog),
            meta: Arc::clone(&head.meta),
        })
    }

    /// Wake, and every open: the newest `Announce` at or below the head, `BoundedCatalog::install` of its root, then replay from `through + 1` (§2.9).
    /// Returns the `through` of the installed root, or zero when the journal has never announced one.
    pub async fn open_from_root(&mut self) -> Result<Pos> {
        if self.writer.is_some() {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/open-writer",
                "An active writer reopens only through a fresh residence"));
        }
        self.committed = None;
        self.clear_exact_mirror();
        self.refresh().await?;
        Ok(self.state().root.as_ref().map_or(Pos(0), |root| root.announce.through))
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
        let next = if !self.stream.ordered_writer_grants {
            None
        } else {
            self.committed.as_ref().and_then(|state| {
                if state.retired.is_some() {
                    return None;
                }
                let head = self.durable_transactions().head();
                if head.meta.has_custody_groups() || head.meta.last_erased().is_some() {
                    return None;
                }
                Some(VerifiedExactState {
                    incarnation: self.incarnation(),
                    head: head.clone(),
                    generation: state.generation,
                    committed_head: state.head.0,
                })
            })
        };
        *self.exact_mirror.write().unwrap_or_else(|e| e.into_inner()) = next;
    }

    /// Returns an already-verified in-memory view covering `basis` together with a
    /// lock-free quorum head probe, so exact historical cuts do not need to replay
    /// newer writes past `basis` while still verifying live journal quorum.
    pub fn exact_quorum_probe(&self, basis: Basis) -> Option<ExactMirrorView> {
        if !self.stream.ordered_writer_grants {
            return None;
        }
        let state = self.committed.as_ref()?;
        if state.retired.is_some() {
            return None;
        }
        let head = self.durable_transactions().head();
        if head.meta.has_custody_groups() || head.meta.last_erased().is_some() {
            return None;
        }
        if basis.incarnation() != self.incarnation() || basis > head.cut().basis {
            return None;
        }
        Some(ExactMirrorView {
            head: head.clone(),
            generation: state.generation,
            committed_head: state.head.0,
            probe: ExactQuorumHeadProbe { stream: self.stream.clone() },
        })
    }

    pub async fn assign_follower(&mut self, owner: &Arc<()>) -> Result<()> {
        if self.writer.is_some() || self.candidate.is_some() || self.assigned_follower.strong_count() != 0 {
            return Err(follower_unavailable());
        }
        self.refresh().await?;
        self.require_active()?;
        self.assigned_follower = Arc::downgrade(owner);
        Ok(())
    }

    /// The assigned follower's applied head and key generation.
    pub fn follower_head(&self, owner: &Arc<()>) -> Result<(HeadState, u64)> {
        let state = self.follower_state(owner)?;
        Ok((state.transactions.head().clone(), state.generation))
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
        let cut = state.transactions.head().cut();
        Ok((cut.basis, state.coordinates.position(state.head)?))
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
        self.committed.as_ref().map(|state| state.generation)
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
        if let Some(lease) = self.writer.as_ref().map(|writer| writer.lease) {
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

    fn journal_budget(&self) -> JournalBudget {
        let state = self.state();
        JournalBudget {
            byte_limit: self.stream.stream_quota_bytes,
            retained_bytes: state.retained_bytes(),
        }
    }

    fn note_flush_pressure(&mut self) {
        if let Some(writer) = &mut self.writer
            && !std::mem::replace(&mut writer.flush_pressure, true)
        {
            self.applied.send_modify(|_| {});
        }
    }

    fn install_committed(&mut self, state: Committed) {
        let head = state.head.0;
        self.applied.send_if_modified(|applied| std::mem::replace(applied, head) != head);
        self.unannounced.set_live(state.transactions.head().live().live_batch_bytes());
        self.committed = Some(state);
        self.historical_retry_at = None;
        self.publish_exact_mirror();
    }

    /// The journal stream holding this database.
    pub fn journal_stream(&self) -> StreamId {
        self.stream.id
    }

    pub fn retained_floor(&self) -> Option<Lsn> {
        self.committed.as_ref().map(|state| state.floor)
    }

    async fn append(&mut self, lease: Lease, record: Record) -> Result<Option<Receipt>> {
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
        self.journal_budget().admit(charge, JournalAppend::Settlement)?;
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
        let result = async {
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
        let at = self.writer.as_mut().ok_or_else(no_writer)?.reserve()?;
        Ok(Append {
            at,
            admit_before: None,
            admission: None,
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
        Box::pin(async move {
        if let Some(writer) = &self.writer
            && !self.before(writer.lease.until)
        {
            tracing::debug!(database = %self.options.database, epoch = ?writer.lease.epoch,
                until_micros = writer.lease.until, upper_micros = self.upper(),
                "Journal writer lease elapsed before replay");
            self.withdraw_writer();
        }
        self.replay(None).await?;
        if self.writer.as_ref().is_some_and(|writer| {
            self.state().retired.is_some() || self.state().epoch > writer.lease.epoch || self.state().released == Some(writer.lease.epoch)
                || !self.before(writer.lease.until)
        }) {
            self.withdraw_writer();
        }
        Ok(())
        }).await
    }

    async fn catch_up(&mut self, end: Lsn) -> Result<()> {
        self.replay(Some(end)).await
    }

    async fn replay(&mut self, end: Option<Lsn>) -> Result<()> {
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
        // A cancelled replay drops the prefix and its writer together.
        let writer = self.writer.take();
        let class = if writer.as_ref().is_some_and(|writer| !writer.recovering) {
            IoClass::Foreground
        } else {
            IoClass::Replay
        };
        let replay = async {
            match end {
                Some(end) => Committed::read_through(&self.stream, &self.catalogs, end, previous).await,
                None => Committed::read_head(&self.stream, &self.catalogs, previous).await,
            }
        };
        let result = IoRegion::in_class(class, replay).await;
        self.writer = writer;
        let replayed = match result {
            Ok(replayed) => replayed,
            Err(ReplayError::Failed { error, .. }) if protected => {
                self.withdraw_writer();
                return Err(error);
            }
            Err(error) => return Err(self.keep_replayed(error)),
        };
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
            .filter(|durable| durable.head().cut() == replay.head().cut())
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

fn store_watch_trim_busy() -> Anomaly {
    Anomaly::new(AnomalyCategory::Busy, "rtdb.store/watch-trim",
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
    Ok(tx.erases())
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
