use std::{collections::BTreeSet, sync::{Arc, Weak}, time::Duration};

use rtdb_crypt::{KeyFailure, tokens::TokenAuthority};
use rtdb_format::journal::Record;
use rtdb_index::{
    catalog::pressure::{Limits, UnannouncedBudget},
    fold_meta::FoldMetaEffect,
    head::{Cut, HeadState},
    store::{KeyRange, StoreWriterHandoff},
};
use rtdb_storage::{IoClass, IoRegion};
use rtdb_stream_journal::{Epoch, JournalError, Lsn, StreamId};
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
    replay::{Catalogs, Committed, JournalCoordinates, ReplayError},
};

mod flush;
mod format_gate;
pub use format_gate::{FORMAT_GATE_CLOSED, FormatGate};
mod funded;
mod key_reclaim;
pub(crate) mod notices;
mod obligations;
mod obligation_sink;
pub use obligation_sink::ObligationSink;
pub use obligations::{Obligation, ObligationReason, ObligationSet};
pub use notices::{DescendantWaker, WakeReason};
pub(crate) mod fork;
pub mod backup;
pub mod restore;
pub mod roots;
mod seat;
pub use seat::Won;
mod park;
pub use park::ColdParked;
mod fresh;
pub use fresh::{FreshCut, FreshProbe};
pub mod due;
pub(crate) mod hold;
mod pipeline;
mod read_fence;
pub use read_fence::AdapterReadView;
mod rotation;
mod scratch_lease;
mod replay_protection;
mod store_floor;
pub(crate) mod store_hold;
mod timed_store;
pub use flush::Parked;
use flush::FlushCut;
pub(crate) use flush::page_cache;
pub use pipeline::WritePipeline;
use pipeline::{Append, AttemptError, Planned, receipt_for};
use rotation::ArmedRotation;
pub use rotation::RotationReceipt;
pub use key_reclaim::{CopyRetention, ErasureObserver, ReclaimedKeys};
pub use timed_store::{TimedStoreAppend, TimedStoreAuthorizer, TimedStoreCommitment, TimedStoreReceipt};
pub use store_hold::{StoreReadTurn, StoreVersionHold, StoreVersionHoldKey, StoreVersionHoldReply, StoreVersionHoldRequest};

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
    keys: DatabaseKeys,
}

impl GenerationChecker {
    pub async fn check(&self, generation: u64) -> Result<()> {
        if self.keys.service().destroyed(self.keys.name(generation)).await? {
            return Err(KeyFailure::Destroyed.into());
        }
        Ok(())
    }
}

/// Passive handle that checks live journal quorum head without holding `MultiDatabase`.
#[derive(Clone)]
pub struct ExactQuorumHeadProbe {
    stream: Stream,
    fresh: Option<FreshProbe>,
}

impl ExactQuorumHeadProbe {
    pub async fn head(&self) -> Result<QuorumHead> {
        if let Some(fresh) = &self.fresh {
            return fresh.quorum_head().await;
        }
        let head = self.stream.head_lin().await.map_err(journal_error)?;
        Ok(QuorumHead { head: head.head.0, last_masking: head.last_masking.0 })
    }
}

/// The journal's linearizable head and the last masking record at or below it, from one probe.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuorumHead {
    pub head: u64,
    pub last_masking: u64,
}

impl QuorumHead {
    /// Whether a head committed through `committed` reads every cut at or below it as this one does.
    pub fn agrees_through(self, committed: u64) -> Result<bool> {
        if self.head < committed {
            return Err(journal_head_regressed(Lsn(self.head), Lsn(committed)));
        }
        Ok(self.last_masking <= committed)
    }
}

/// The committed head, the generation it reads with and the root it was built on, swapped whole on each install.
#[derive(Clone)]
struct VerifiedExactState {
    incarnation: [u8; 16],
    head: HeadState,
    generation: u64,
    root: Option<rtdb_maintenance::jobs::JobRoot>,
    committed_head: u64,
}

/// Passive snapshot returned by `ExactQuorumMirror::probe`.
pub struct ExactMirrorView {
    pub head: HeadState,
    pub generation: u64,
    pub root: Option<rtdb_maintenance::jobs::JobRoot>,
    pub committed_head: u64,
    pub probe: ExactQuorumHeadProbe,
}

/// Passive: the latest committed head, read without contending on `MultiDatabase`.
/// Only `MultiDatabase` writes it, and nobody waits on it.
#[derive(Clone)]
pub struct ExactQuorumMirror {
    stream: Stream,
    fresh: Option<FreshProbe>,
    snapshot: Arc<std::sync::RwLock<Option<VerifiedExactState>>>,
}

impl ExactQuorumMirror {
    /// The mirrored head, when it covers `basis`.
    /// Its cuts read as the confirmed path's do only while the journal holds no masking record past `committed_head`.
    pub fn probe(&self, basis: Basis) -> Option<ExactMirrorView> {
        let guard = self.snapshot.read().unwrap_or_else(|e| e.into_inner());
        let state = guard.as_ref()?;
        if basis.incarnation() != state.incarnation || basis > state.head.cut().basis {
            return None;
        }
        Some(ExactMirrorView {
            head: state.head.clone(),
            generation: state.generation,
            root: state.root,
            committed_head: state.committed_head,
            probe: ExactQuorumHeadProbe { stream: self.stream.clone(), fresh: self.fresh.clone() },
        })
    }
}

pub use rtdb_index::fold_meta::{DEFAULT_HISTORY_WINDOW, MAX_HISTORY_WINDOW};

pub struct MultiOptions {
    pub database: Uuid,
    /// The log holding the database.
    pub stream: StreamId,
    /// The bound on this node's clock error, which widens every time bound it samples.
    pub drift_micros: i64,
    /// The bounds of this database's holder memory (bounded-holder-cutover §1).
    pub limits: Limits,
    /// The caps on the fold metadata's maps.
    pub fold_meta_limits: rtdb_index::fold_meta::FoldMetaLimits,
    /// The oldest a live batch may grow before a flush cut writes it out.
    pub flush_max_age: Duration,
    /// How long the holder waits before waking the same lagging fork descendant again.
    pub notice_cadence: Duration,
    /// This database's share of node `cache_bytes`, for its catalog pages.
    pub cache_bytes: u64,
    /// The node budget the flush, the prefetched read sets and the page cache charge.
    pub memory: Arc<MemoryBudget>,
    /// The node buffer pool prefetch reads catalog files through.
    pub buffers: Arc<rtdb_storage::cache::BufferPool>,
    /// Signed time, which admits timed Store writes.
    pub stamps: Arc<dyn crate::StampSource>,
    pub ledgers: Arc<crate::domain::Ledgers>,
    /// The domain's units, which a writer seals through `sealing`.
    pub units: rtdb_storage::sealing::unit_store::UnitStore,
    /// The storage domain, whose objects the database's erasure notices are named under.
    pub domain: String,
    pub erasure_observer: Option<Arc<dyn ErasureObserver>>,
    /// The control plane's port for starting a parked descendant that owes one of this database's erasure notices.
    pub waker: Option<Arc<dyn notices::DescendantWaker>>,
    /// The control plane's due items, armed before each commit that changes the database's obligations is acknowledged.
    pub obligation_sink: Option<Arc<dyn ObligationSink>>,
    /// The pool's format gate, which a writer's format may not run past.
    pub format_gate: Option<Arc<dyn FormatGate>>,
    /// How long past its retirement deadline a retired generation may wait for what still needs it: the erasure deadline.
    pub retired_generation_grace: Duration,
    /// The storage domain the database lives in, whose collection erases the ancestor copies its erases supersede.
    pub domain_storage: crate::domain::DomainStorage,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role {
    Follower,
    Writer(Epoch),
}

/// The Writer tenure this residence appends under: the epoch the control plane claimed before handing over the log.
/// The keepers fence it; nothing here can extend or renew it.
#[derive(Clone, Copy)]
struct Tenure {
    epoch: Epoch,
}

#[derive(Clone, Copy)]
struct JournalBudget {
    byte_limit: Option<u64>,
    retained_bytes: Option<u64>,
}

#[derive(Clone, Copy)]
enum JournalAppend {
    Transaction,
    Control,
    Settlement,
    Flush,
}

impl JournalAppend {
    fn limit(self, total: u64, reserve: u64) -> u64 {
        match self {
            Self::Transaction => total - total / 4,
            Self::Control => total - 3 * reserve,
            Self::Settlement => total - 2 * reserve,
            Self::Flush => total - reserve,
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
    tenure: Tenure,
    pipeline: TransactPipeline,
    /// The writer is its journal's sequencer: every record it appends reserves its `Lsn` here.
    next: Lsn,
    acknowledged: Lsn,
    recovering: bool,
    flush_pressure: bool,
    rotation: Option<ArmedRotation>,
    /// When this writer last trimmed its log to records of the current epoch, by this node's clock: liveness only.
    trimmed_at: Timestamp,
}

impl Writer {
    /// Reserves the next journal position for a record that is not a decision (`Pin`, `Hold`, …).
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

/// One serialized database residence: a writer when its residence was given a tenure, else a scratch reader.

pub struct MultiDatabase {
    options: MultiOptions,
    stream: Stream,
    store: Arc<dyn ObjectStore>,
    clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    /// The tenure this residence was opened under; `None` for a scratch residence, which never appends.
    tenure: Option<Tenure>,
    /// The head this residence writes under, once `open_writer` installed it.
    seat: Option<seat::WriterSeat>,
    /// The head register a reader's fresh reads query, once the control plane handed it over.
    fresh: Option<FreshProbe>,
    token_keys: Arc<StoredTokenKeys>,
    tokens: TokenAuthority,
    /// One per residence, so each observation covers the ones before it.
    decision_clock: Arc<rtdb_tx::StampDecisionClock>,
    row_custody: bool,
    catalogs: Catalogs,
    flush_cut: FlushCut,
    /// The unannounced bytes admitted and not yet absorbed into a flush (§2.1).
    unannounced: Arc<UnannouncedBudget>,
    /// Set while `park` runs: admission refuses new batches.
    parking: bool,
    committed: Option<Committed>,
    exact_mirror: Arc<std::sync::RwLock<Option<VerifiedExactState>>>,
    applied: tokio::sync::watch::Sender<u64>,
    writer: Option<Writer>,
    assigned_follower: Weak<()>,
    store_reads: store_hold::StoreReads,
    /// Set once the journal moved backwards (`rtdb/journal-regressed`). Every
    /// later catch-up refuses with it: nothing rebuilds a rewound journal.
    regressed: Option<Anomaly>,
    /// A scratch residence's lease on the root it installed last.
    scratch_lease: Option<scratch_lease::ScratchLease>,
    /// When each laggard descendant was last woken, so it is woken at most once per collection grace.
    woken: std::collections::BTreeMap<Uuid, i64>,
    /// While an ancestor's notice is applied, its `erase_by`: the erase applying it writes its own notice before the
    /// `NoticeApplied` that folds the bound, and that notice has to carry it on to this incarnation's descendants.
    applying_erase_by: Option<Timestamp>,
    /// Holds each cut's upload until a test releases a permit.
    #[cfg(test)]
    upload_gate: Option<Arc<tokio::sync::Semaphore>>,
    /// How many derived publications the pipeline's waiting slot holds.
    #[cfg(test)]
    waiting_held: Arc<std::sync::atomic::AtomicUsize>,
}

impl MultiDatabase {
    /// A residence over `stream`, through `DomainStorage`. With a tenure it opens as the writer at its next
    /// `open_from_root`; without one it only reads.
    pub(crate) fn open(
        options: MultiOptions,
        stream: Stream,
        store: Arc<dyn ObjectStore>,
        clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
        tenure: Option<Epoch>,
    ) -> Result<Self> {
        if options.drift_micros < 0 {
            return Err(Anomaly::incorrect("rtdb/invalid-clock-drift", "The clock drift bound is negative"));
        }
        let token_keys = Arc::new(StoredTokenKeys::new(
            Arc::clone(&store), format!("~rtdb-v1/{}", options.database.simple()), stream.keys.domain(), 1,
        ));
        let tokens = TokenAuthority::new(options.database, Arc::clone(stream.keys.service()), stream.keys.domain(), token_keys.clone());
        let catalogs = Catalogs {
            store: Arc::clone(&store), cache: flush::page_cache(options.cache_bytes, &options.memory), memory: Arc::clone(&options.memory),
            fold_meta_limits: options.fold_meta_limits,
        };
        let flush_cut = FlushCut::new(&options.limits, options.flush_max_age, Arc::clone(&options.memory));
        let unannounced = UnannouncedBudget::new(options.limits)?;
        let decision_clock = Arc::new(rtdb_tx::StampDecisionClock::new(Arc::clone(&options.stamps), *options.database.as_bytes()));
        Ok(Self {
            stream,
            options,
            store,
            clock,
            tenure: tenure.map(|epoch| Tenure { epoch }),
            seat: None,
            fresh: None,
            token_keys,
            tokens,
            decision_clock,
            row_custody: false,
            catalogs,
            flush_cut,
            unannounced,
            parking: false,
            committed: None,
            exact_mirror: Arc::new(std::sync::RwLock::new(None)),
            applied: tokio::sync::watch::channel(0).0,
            writer: None,
            assigned_follower: Weak::new(),
            store_reads: store_hold::StoreReads::default(),
            regressed: None,
            scratch_lease: None,
            woken: std::collections::BTreeMap::new(),
            applying_erase_by: None,
            #[cfg(test)]
            upload_gate: None,
            #[cfg(test)]
            waiting_held: Arc::default(),
        })
    }

    /// Creates the incarnation's first key generation and token keys; both are idempotent.
    pub(crate) async fn create_keys(&self) -> Result<()> {
        self.stream.create_keys().await?;
        self.options.units.keys().create(self.stream.keys.name(1)).await?;
        self.token_keys.install(&self.stream.keys, 1).await
    }

    pub fn retained_journal_bytes(&self) -> Option<u64> {
        self.committed.as_ref().and_then(Committed::retained_bytes)
    }

    pub fn token_authority(&self) -> TokenAuthority { self.tokens.clone() }

    /// Has compaction keep the versions superseded within the last `window` of system time in this database's
    /// current files, from the record this appends on; refuses a window past [`MAX_HISTORY_WINDOW`].
    pub async fn set_history_window(&mut self, window: Duration) -> Result<()> {
        let tenure = self.authority()?;
        let micros = u64::try_from(window.as_micros()).unwrap_or(u64::MAX);
        let effect = FoldMetaEffect::SetHistoryWindow { micros };
        self.state().transactions.head().meta.apply(effect)?;
        self.append_control(tenure, Record::HistoryWindow { micros }).await
    }

    /// The earliest system time from which an old-cut read is readable: the head image's folded history floor,
    /// [`rtdb_index::catalog::FoldImage::read_floor`], the same on the holder and on every follower that has applied
    /// as far.
    pub fn history_floor(&self) -> Timestamp { self.state().transactions.head().catalog.fold().read_floor() }

    /// How far back in system time this database keeps superseded versions in its current files, as of its head;
    /// zero keeps only what is current.
    pub fn history_window(&self) -> Duration { self.state().transactions.head().meta.history_window() }

    /// Row erasure completes by rotating past the generation that sealed the erased rows and destroying it under a
    /// reclamation grant; custody groups are generations of their own in the same key service.
    pub fn with_row_custody(mut self) -> Result<Self> {
        self.row_custody = true;
        Ok(self)
    }

    pub fn supports_row_custody(&self) -> bool { self.row_custody }

    /// Token key `n` lives and dies with data generation `n`: `rotate_keys` installs the next one, and
    /// `destroy_retired_generation` destroys both together.
    pub async fn finish_token_rotation(&mut self, generation: u64, _unreadable_by: i64) -> Result<()> {
        self.refresh().await?;
        if self.state().generation < generation { return Err(no_writer()); }
        self.token_keys.install(&self.stream.keys, generation).await.map(drop)
    }

    /// Token keys retire with their data generation, which only a reclamation grant destroys.
    pub async fn destroy_retired_token_key(&self, _generation: u64) -> Result<()> {
        Err(Anomaly::unsupported("rtdb/token-key-destruction",
            "A token key is destroyed with its data generation, under a reclamation grant (destroy_retired_generation)"))
    }

    pub fn incarnation(&self) -> [u8; 16] {
        *self.options.database.as_bytes()
    }

    pub fn role(&self) -> Role {
        self.writer
            .as_ref()
            .filter(|writer| !writer.recovering)
            .map_or(Role::Follower, |writer| Role::Writer(writer.tenure.epoch))
    }

    fn install_writer(&mut self, tenure: Tenure) -> Result<()> {
        self.writer = Some(Writer {
            tenure,
            pipeline: self.new_pipeline()?,
            next: next(self.state().head)?,
            acknowledged: self.state().head,
            recovering: false,
            flush_pressure: false,
            rotation: None,
            trimmed_at: (self.clock)(),
        });
        Ok(())
    }

    async fn refuse_pending(&mut self, tenure: Tenure) -> Result<()> {
        if let Some(terminal) = self.state().transactions.recover_pending() {
            if self.writer.is_some() {
                self.withdraw_writer();
                return Err(no_writer());
            }
            self.append(tenure, envelope(terminal, self.state().coordinates)?).await?;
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
        } else if obligation_sink::revokes_custody(request) {
            self.arm_obligations().await;
        }
        self.project_receipt(result?, scope)
    }

    async fn transact_serial(
        &mut self,
        request: &Transact,
        scope: Option<ScopedTransact<'_>>,
    ) -> Result<Receipt> {
        self.refresh().await?;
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
        let tenure = self.authority()?;
        if request.uses_erasure() && write_erases(&write)?
            && let Err(error) = self.check_erase_storage(tenure).await
        {
            let pipeline = self.new_pipeline()?;
            self.writer.as_mut().ok_or_else(no_writer)?.pipeline = pipeline;
            return Err(error);
        }
        let original = write.at;
        let (upper, receipts) = self.commit_one(tenure, write).await?;
        // Before the rotation that `complete_erase_receipt` runs starts the erasure deadline.
        if request.uses_erasure() {
            self.write_owed_notice(self.state().coordinates.position(original)?).await?;
        }
        if request.window.before.is_none() {
            let receipt = receipt_for(receipts, self.state().coordinates.position(original)?, &request.key)?;
            return self.complete_erase_receipt(receipt, scope).await;
        }
        let (terminal, _) = self
            .decide_terminal(tenure, original, upper)
            .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
        let position = terminal.at;
        let (_, receipts) = self.commit_one(tenure, terminal).await?;
        let receipt = receipt_for(receipts, self.state().coordinates.position(position)?, &request.key)?;
        self.complete_erase_receipt(receipt, scope).await
    }

    pub async fn original_custody_receipt(&mut self, key: &[u8], basis: Basis) -> Result<Receipt> {
        self.refresh().await?;
        Ok(self.durable_lookup(BTreeSet::new(), |state, set| state.original_custody_receipt(set, key, None, basis)).await?.0)
    }

    pub async fn store_writer_handoff_receipt(&mut self, handoff: StoreWriterHandoff) -> Result<Receipt> {
        self.confirm_linearizable().await?;
        Ok(self.durable_lookup(BTreeSet::new(), |state, set| state.store_writer_handoff_receipt(set, handoff)).await?.0)
    }

    pub async fn original_writer_receipt(&mut self, key: &[u8], basis: Basis) -> Result<Receipt> {
        self.refresh().await?;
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
    /// Opens per §2.9: installs the newest announced root, replays the retained records above it and, under a tenure,
    /// opens the writer at the head. Reports the root's `through`.
    pub async fn open_from_root(&mut self) -> Result<Pos> {
        if self.writer.is_some() {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/open-writer",
                "An active writer reopens only through a fresh residence"));
        }
        self.committed = None;
        self.clear_exact_mirror();
        self.refresh().await?;
        if let Some(tenure) = self.tenure {
            if self.state().epoch > tenure.epoch {
                return Err(journal_error(JournalError::Fenced { current: self.state().epoch, tenure: rtdb_stream_journal::Tenure::Writer }));
            }
            self.start_writer(tenure, None).await?;
        }
        if let crate::domain::Ledgers::Scratch(ledger) = self.options.ledgers.as_ref() {
            self.lease_scratch_root(Arc::clone(ledger)).await?;
        }
        let state = self.state();
        Ok(state.root.as_ref().map(|root| root.announce.through)
            .or(state.forked.map(|(_, pin)| Pos(pin.at)))
            .unwrap_or(Pos(0)))
    }

    /// Settles what a previous writer left pending, installs this residence's writer at the head and appends `first`
    /// as its first record, then raises the format floor and finishes a pending erasure.
    async fn start_writer(&mut self, tenure: Tenure, first: Option<Record>) -> Result<()> {
        self.refuse_pending(tenure).await?;
        self.install_writer(tenure)?;
        let started = async {
            if let Some(first) = first {
                self.append_control(tenure, first).await?;
            }
            self.register_roots(tenure, None).await?;
            self.raise_format_floor(tenure).await?;
            self.finish_pending_erasure().await
        }.await;
        if started.is_err() {
            self.withdraw_writer();
        }
        started
    }

    /// Leases the root a scratch residence installed, replacing its lease on the one before.
    async fn lease_scratch_root(&mut self, ledger: Arc<rtdb_storage::reclaim::key_ledger::LeaseLedger>) -> Result<()> {
        let inc = self.options.database;
        let Some((through, digest)) = self.state().newest_root().map(|root| (root.announce.through.0, root.announce.root)) else {
            self.scratch_lease = None;
            return Ok(());
        };
        let keys = crate::domain::registered_root(self.store.as_ref(), inc, through, digest).await?.unwrap_or_default();
        let root = rtdb_storage::reclaim::key_ledger::LeasedRoot { inc, through, digest };
        self.scratch_lease = Some(scratch_lease::ScratchLease::take(ledger, Arc::clone(&self.clock), root, keys).await?);
        Ok(())
    }

    /// A lock-free mirror of the committed head, for reads that need not confirm the writer's tenure.
    pub fn exact_mirror(&self) -> ExactQuorumMirror {
        ExactQuorumMirror {
            stream: self.stream.clone(),
            fresh: self.fresh.clone(),
            snapshot: Arc::clone(&self.exact_mirror),
        }
    }

    pub(crate) fn clear_exact_mirror(&self) {
        *self.exact_mirror.write().unwrap_or_else(|e| e.into_inner()) = None;
    }

    fn publish_exact_mirror(&self) {
        let next = self.committed.as_ref().map(|state| VerifiedExactState {
            incarnation: self.incarnation(),
            head: self.durable_transactions().head().clone(),
            generation: state.generation,
            root: self.job_root(),
            committed_head: state.head.0,
        });
        *self.exact_mirror.write().unwrap_or_else(|e| e.into_inner()) = next;
    }

    pub async fn assign_follower(&mut self, owner: &Arc<()>) -> Result<()> {
        if self.writer.is_some() || self.tenure.is_some() || self.assigned_follower.strong_count() != 0 {
            return Err(follower_unavailable());
        }
        self.refresh().await?;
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
        self.committed.as_ref().ok_or_else(follower_unavailable)
    }

    pub async fn follower_writer_head(&mut self, owner: &Arc<()>) -> Result<(Basis, u64)> {
        self.follower_state(owner)?;
        self.refresh().await?;
        let state = self.follower_state(owner)?;
        let cut = state.transactions.head().cut();
        Ok((cut.basis, state.coordinates.position(state.head)?))
    }

    pub async fn check_generation(&self, generation: u64) -> Result<()> {
        self.generation_checker().check(generation).await
    }

    pub fn generation_checker(&self) -> GenerationChecker {
        GenerationChecker { keys: self.stream.keys.clone() }
    }

    pub fn generation(&self) -> Option<u64> {
        self.committed.as_ref().map(|state| state.generation)
    }

    /// Watches the journal position this residence has applied, and the journal past it.
    pub fn watch_applied(&self) -> AppliedWatch {
        AppliedWatch { applied: self.applied.subscribe(), stream: self.stream.clone() }
    }

    fn journal_budget(&self) -> JournalBudget {
        let state = self.state();
        JournalBudget {
            byte_limit: self.stream.quota_bytes(),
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

    /// The bytes written and not yet in a flushed root: the live set, the frozen set a flush is uploading included,
    /// and what admission reserved for batches still applying. The quantity admission counts against the unannounced
    /// budget.
    pub fn unflushed_bytes(&self) -> u64 {
        self.unannounced.unannounced()
    }

    /// The parent this database succeeds as a declared loss, from the marker its `ForkRoot` set in its fold: it serves
    /// only once `lost/<parent>` names it.
    pub fn lost_parent(&self) -> Option<Uuid> {
        self.committed.as_ref()?.transactions.head().meta.succeeds_loss().map(Uuid::from_bytes)
    }

    fn install_committed(&mut self, state: Committed) {
        let head = state.head.0;
        self.applied.send_if_modified(|applied| std::mem::replace(applied, head) != head);
        self.unannounced.set_live(state.transactions.head().live().live_batch_bytes());
        self.committed = Some(state);
        self.publish_exact_mirror();
    }

    /// The journal stream holding this database.
    pub fn journal_stream(&self) -> StreamId {
        self.stream.id
    }

    pub fn retained_floor(&self) -> Option<Lsn> {
        self.committed.as_ref().map(|state| state.floor)
    }

    async fn append(&mut self, tenure: Tenure, record: Record) -> Result<Option<Receipt>> {
        let at = next(self.state().head)?;
        let entry = Entry {
            epoch: tenure.epoch,
            generation: self.state().generation,
            record,
        };
        let encoded = self.stream.encode(at, &entry, None).await?;
        let tail: [u8; 32] = Sha256::digest(&encoded.bytes).into();
        let charge = retained_charge(encoded.bytes.len());
        self.require_authority(tenure)?;
        self.journal_budget().admit(charge, JournalAppend::Settlement)?;
        match self.stream.append(tenure.epoch, vec![(at, encoded)]).await {
            Ok(head) if head == at => {}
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
                "stream_id": format!("{:032x}", self.stream.id.0), "epoch": tenure.epoch.0,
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
        self.require_authority(tenure)?;
        Ok(receipt)
    }

    /// Settles what the writer left pending and withdraws it. The control plane releases the tenure afterwards; this
    /// residence appends nothing more under it.
    pub async fn shutdown_writer(&mut self) -> Result<()> {
        let result = async {
            let Ok(tenure) = self.authority() else { return Ok(()) };
            self.refuse_pending(tenure).await?;
            self.finish_pending_erasure().await
        }.await;
        self.tenure = None;
        self.withdraw_writer();
        result
    }

    async fn append_control(&mut self, tenure: Tenure, record: Record) -> Result<()> {
        self.append_control_in_generation(tenure, self.state().generation, record)
            .await
    }

    async fn append_control_in_generation(
        &mut self,
        tenure: Tenure,
        generation: u64,
        record: Record,
    ) -> Result<()> {
        Box::pin(async move {
        let write = self.reserve_control(tenure, generation, record)?;
        self.commit_one(tenure, write).await?;
        Ok(())
        }).await
    }

    fn reserve_control(&mut self, tenure: Tenure, generation: u64, record: Record) -> Result<Append> {
        self.authority()?;
        let at = self.writer.as_mut().ok_or_else(no_writer)?.reserve()?;
        Ok(Append {
            at,
            admit_before: None,
            admission: None,
            settled: None,
            entry: Entry {
                epoch: tenure.epoch,
                generation,
                record,
            },
        })
    }

    fn mutation_failed(&mut self, error: JournalError) -> Anomaly {
        if matches!(error, JournalError::Fenced { .. } | JournalError::Unauthorized | JournalError::Ended { .. }) {
            self.tenure = None;
        }
        if matches!(error, JournalError::Fenced { .. } | JournalError::Unauthorized | JournalError::Ended { .. }
            | JournalError::Conflict { .. } | JournalError::Unavailable)
        {
            self.withdraw_writer();
        }
        journal_error(error)
    }

    async fn refresh(&mut self) -> Result<()> {
        Box::pin(async move {
        self.replay(None).await?;
        if self.writer.as_ref().is_some_and(|writer| self.state().epoch > writer.tenure.epoch) {
            self.tenure = None;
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
    fn authority(&self) -> Result<Tenure> {
        if let Some(writer) = self.writer.as_ref().filter(|writer| !writer.recovering) {
            return Ok(writer.tenure);
        }
        tracing::debug!(database = %self.options.database, caller = %std::panic::Location::caller(),
            local_epoch = ?self.writer.as_ref().map(|writer| writer.tenure.epoch),
            journal_epoch = ?self.committed.as_ref().map(|state| state.epoch),
            recovering = self.writer.as_ref().is_some_and(|writer| writer.recovering), "Journal writer refused authority");
        Err(no_writer())
    }

    /// An admitted operation continues only while the writer it was admitted under is still this residence's writer.
    fn require_authority(&mut self, tenure: Tenure) -> Result<()> {
        if self.writer.as_ref().is_none_or(|writer| writer.tenure.epoch != tenure.epoch) {
            return Err(no_writer());
        }
        Ok(())
    }

    fn upper(&self) -> i64 {
        (self.clock)().0.saturating_add(self.options.drift_micros)
    }

    fn lower(&self) -> i64 {
        (self.clock)().0.saturating_sub(self.options.drift_micros)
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
        "This node has no active writer tenure",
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
