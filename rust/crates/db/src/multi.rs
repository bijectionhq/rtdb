use std::{collections::BTreeSet, sync::{Arc, Weak}, time::Duration};

use rtdb_crypt::tokens::TokenAuthority;
use rtdb_format::db_log::Record;
use rtdb_index::{
    catalog::pressure::{Limits, UnpublishedBudget},
    fold_meta::FoldMetaEffect,
    head::{Cut, HeadState},
    store::{KeyRange, StoreWriterHandoff},
};
use rtdb_storage::{IoClass, IoRegion};
use logkeeper_contract::Lsn;
use rtdb_log::DbLogError;
use rtdb_store::{DatabaseKeys, StoredTokenKeys};
use rtdb_storage::ObjectStore;
use rtdb_tx::transact::{
    Decision, Erasure, Frame, Receipt, ScopedTransact, Transact, TransactPipeline, TransactState,
    TransactionRecord,
};
use rtdb_types::{Anomaly, AnomalyCategory, MemoryBudget, Result, Timestamp, rtdb_v1::Basis};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use rtdb_log::db_log::{DbLog, Epoch, QuorumHead, db_log_error, next, retained_charge};

use crate::head::Catalogs;

use crate::log_entry::{Entry, RecordLog};
use crate::replay::{Committed, LogCoordinates, ReplayError};

mod flush;
mod format_gate;
pub use format_gate::{FORMAT_GATE_CLOSED, FormatGate};
mod funded;
mod reclaim;
mod custody;
mod erase_ledger;
mod erase_port;
pub use erase_port::EraseSite;
mod erase_predicate;
mod obligations;
mod obligation_sink;
pub use obligation_sink::ObligationSink;
pub use obligations::{Obligation, ObligationReason, ObligationSet, Owing};
pub(crate) mod fork;
pub mod adapter_erase;
pub mod adapter_submit;
pub mod ingest;
pub mod backup;
pub mod restore;
pub mod roots;
mod seat;
pub use seat::{ResealRefused, Roll, Withdrawn, Won, checked_head};
pub mod parent_roots;
mod park;
pub use park::ColdParked;
mod fresh;
pub use fresh::{FreshCut, FreshProbe, WeakFreshProbe};
#[cfg(feature = "test-util")]
pub mod test_support;
mod pipeline;
mod store_floor;
pub(crate) mod store_hold;
mod timed_store;
pub use flush::Parked;
use flush::FlushCut;
pub(crate) use flush::page_cache;
pub use pipeline::{PlannedPublisher, WritePipeline};
use pipeline::{Append, AttemptError, Planned, receipt_for};
pub use reclaim::ReclaimedKeys;
pub use timed_store::{TimedStoreAppend, TimedStoreAuthorizer, TimedStoreCommitment, TimedStoreReceipt};
pub use store_hold::{StoreReadTurn, StoreVersionHold, StoreVersionHoldKey, StoreVersionHoldReply, StoreVersionHoldRequest};

/// Wakes a waiter when its database applies a new log position, or when the log holds an entry the database has not applied, such as one another writer appended.
/// It never holds the database, so the waiter reads afresh after each wake.
pub struct AppliedWatch {
    applied: tokio::sync::watch::Receiver<u64>,
    db_log: DbLog,
}

impl AppliedWatch {
    pub fn position(&self) -> u64 { *self.applied.borrow() }

    /// Marks the database's current applied position seen.
    pub fn mark_seen(&mut self) {
        let _ = self.applied.borrow_and_update();
    }

    /// Returns at `until`, or once the database applies a position not marked seen, or once the log holds an entry past the database's applied position.
    pub async fn changed(&mut self, until: tokio::time::Instant) -> Result<()> {
        let applied = Lsn(*self.applied.borrow());
        tokio::select! {
            changed = self.applied.changed() => changed.map_err(|_| Anomaly::new(
                AnomalyCategory::Unavailable, "rtdb/database-closed", "The database closed",
            )),
            held = self.db_log.wait_after(applied, until) => held,
            _ = tokio::time::sleep_until(until) => Ok(()),
        }
    }

    /// Waits until this database applies a local log position not yet marked seen,
    /// without starting a log long poll.
    pub async fn local_changed(&mut self) -> Result<()> {
        self.applied.changed().await.map_err(|_| Anomaly::new(
            AnomalyCategory::Unavailable, "rtdb/database-closed", "The database closed",
        ))
    }

    /// Waits until this database's applied position reaches at least `target`.
    pub async fn wait_local_at_least(&mut self, target: u64) -> Result<()> {
        self.applied
            .wait_for(|&applied| applied >= target)
            .await
            .map(|_| ())
            .map_err(|_| Anomaly::new(
                AnomalyCategory::Unavailable, "rtdb/database-closed", "The database closed",
            ))
    }
}

/// Passive handle that checks live log quorum head without holding `MultiDatabase`.
#[derive(Clone)]
pub struct ExactQuorumHeadProbe {
    fresh: FreshProbe,
}

impl ExactQuorumHeadProbe {
    pub async fn head(&self) -> Result<QuorumHead> {
        self.fresh.quorum_head().await
    }
}

/// The committed head and the root it was built on, swapped whole on each install.
#[derive(Clone)]
struct VerifiedExactState {
    database_id: [u8; 16],
    head: HeadState,
    root: Option<rtdb_maintenance::jobs::JobRoot>,
    committed_head: u64,
    /// The newest entry of each erase ledger of the lineage chain `head` masks; `None` before the first read of them.
    ledgers: Option<rtdb_maintenance::jobs::LedgerMark>,
    /// The newest revocation record of each ancestor `head` masks; `None` before the first read of them.
    revocations: Option<crate::domain::erase_ledger::RevocationMark>,
}

/// Passive snapshot returned by `ExactQuorumMirror::probe`.
pub struct ExactMirrorView {
    pub head: HeadState,
    pub root: Option<rtdb_maintenance::jobs::JobRoot>,
    pub committed_head: u64,
    pub probe: ExactQuorumHeadProbe,
    ledgers: Option<rtdb_maintenance::jobs::LedgerMark>,
    revocations: Option<crate::domain::erase_ledger::RevocationMark>,
    listing: LedgerListing,
}

/// Where a lineage chain's erase ledgers are listed: the domain's store, under the domain's name, and where their
/// masking marks are read when the domain keeps them.
#[derive(Clone)]
struct LedgerListing {
    store: Arc<dyn ObjectStore>,
    domain: String,
    marks: Option<crate::domain::erase_ledger::MaskingMarks>,
    database: Uuid,
}

impl ExactMirrorView {
    /// Whether every erase ledger of the lineage chain still ends at the entry the mirrored head masks under, and every
    /// ancestor's revocation records at the record, so that an ancestor's erase or custody revocation since then counts
    /// as masking past the head; a head that never read its ledgers does not.
    pub async fn ledgers_unchanged(&self) -> Result<bool> {
        let (Some(mark), Some(revocations)) = (&self.ledgers, &self.revocations) else { return Ok(false) };
        let chain = mark.0.iter().map(|(db, _)| Uuid::from_bytes(*db)).collect::<Vec<_>>();
        let LedgerListing { store, domain, marks, database } = &self.listing;
        if let Some(marks) = marks {
            return Ok(!revocations.marked_past(marks, *database, mark).await?);
        }
        Ok(!crate::domain::erase_ledger::overtaken(store.as_ref(), domain, &chain, mark).await?
            && !revocations.overtaken(store.as_ref(), domain).await?)
    }
}

/// Passive: the latest committed head, read without contending on `MultiDatabase`.
/// Only `MultiDatabase` writes it, and nobody waits on it.
#[derive(Clone)]
pub struct ExactQuorumMirror {
    fresh: Option<FreshProbe>,
    snapshot: Arc<std::sync::RwLock<Option<VerifiedExactState>>>,
    listing: LedgerListing,
}

impl ExactQuorumMirror {
    /// The mirrored head, when it covers `basis` and a fresh probe can confirm it.
    /// Its cuts read as the confirmed path's do only while the log holds no masking record past `committed_head`.
    pub fn probe(&self, basis: Basis) -> Option<ExactMirrorView> {
        let fresh = self.fresh.clone()?;
        let guard = self.snapshot.read().unwrap_or_else(|e| e.into_inner());
        let state = guard.as_ref()?;
        if basis.database_id() != state.database_id || basis > state.head.cut().basis {
            return None;
        }
        Some(ExactMirrorView {
            head: state.head.clone(),
            root: state.root,
            committed_head: state.committed_head,
            probe: ExactQuorumHeadProbe { fresh },
            ledgers: state.ledgers.clone(),
            revocations: state.revocations.clone(),
            listing: self.listing.clone(),
        })
    }
}

pub use rtdb_index::fold_meta::{DEFAULT_HISTORY_WINDOW, MAX_HISTORY_WINDOW};

/// How long an adapter receipt answers a retry in a deployment that names none
/// (`MultiOptions::adapter_receipt_retention`), as long as the lifecycle's retry keys.
pub const DEFAULT_ADAPTER_RECEIPT_RETENTION: Duration = rtdb_tx::transact::ADAPTER_RECEIPT_RETENTION;

/// The erase backlog a deployment that names none runs with (`MultiOptions::erase_backlog`).
pub const DEFAULT_ERASE_BACKLOG: usize = 64;

/// The erase-ledger bytes a deployment that names none lets one database hold in memory
/// (`MultiOptions::erase_ledger_bytes`).
pub const DEFAULT_ERASE_LEDGER_BYTES: u64 = 64 << 20;

/// The data and search-run pages one erase job pass reads for its audit in a deployment that names none
/// (`DomainOptions::erase_audit_pages`).
pub const DEFAULT_ERASE_AUDIT_PAGES: usize = 16_384;

pub struct MultiOptions {
    pub database: Uuid,
    /// The bound on this node's clock error, an ordering hint for the Store ordering clock and nothing else.
    /// Visibility, expiry, deletion and admission take keeper-witnessed time (`Log::witness`), never this bound.
    pub drift_micros: i64,
    /// The bounds of this database's writer memory (bounded-writer-cutover §1).
    pub limits: Limits,
    /// The caps on the fold metadata's maps.
    pub fold_meta_limits: rtdb_index::fold_meta::FoldMetaLimits,
    /// The oldest a live batch may grow before a flush cut writes it out.
    pub flush_max_age: Duration,
    /// This database's share of node `cache_bytes`, for its catalog pages.
    pub cache_bytes: u64,
    /// The node budget the flush, the prefetched read sets and the page cache charge.
    pub memory: Arc<MemoryBudget>,
    /// The node budget the database's buffer pool, over `units`, shares with every other database's.
    pub buffer_budget: Arc<rtdb_storage::cache::CacheBudget>,
    /// Replaces the keeper-witnessed interval timed and funded writes are decided on, for a simulation that drives
    /// time itself.
    pub time_witnesses: Option<Arc<dyn rtdb_log::WitnessSource>>,
    /// The domain's key service narrowed to this database, which holds its token keys.
    pub token_key_service: DatabaseKeys,
    /// This database's custody group keys, in the key home under its fork family's lineage.
    pub custody_keys: Arc<dyn rtdb_crypt::CustodyKeys>,
    /// The most erases of this database that may wait for their erase job before a new one is refused
    /// `Overloaded{erase}`.
    pub erase_backlog: usize,
    /// The most bytes this database holds of its lineage chain's erase ledgers, counted at
    /// [`erase_ledger::SUBJECT_BYTES`](crate::domain::erase_ledger::SUBJECT_BYTES) per erased iid. A chain whose ledgers
    /// hold more is refused `Overloaded{erase}` at each refresh until compaction of the chain's databases, or fewer
    /// erases, bring it back under.
    pub erase_ledger_bytes: u64,
    /// How long an adapter receipt answers a retry, by the keeper-witnessed lower bound on now; the database's readable
    /// history window caps it.
    pub adapter_receipt_retention: Duration,
    /// `T_INFLIGHT`: past an erase's admission time plus this, work whose masks miss the erase is refused
    /// `rtdb/erased-since-basis`; the erase's receipt states it.
    pub erase_inflight: rtdb_index::erase_inflight::EraseInflight,
    /// The domain's units confined to the database's fork family, which every read the database makes goes through
    /// and a writer seals its publications under.
    pub units: rtdb_storage::sealing::unit_store::LineageStore,
    /// The storage domain, whose objects the database's erase ledger is named under.
    pub domain: String,
    /// The control plane's due items, armed before each commit that changes the database's obligations is acknowledged.
    pub obligation_sink: Option<Arc<dyn ObligationSink>>,
    /// The pool's format gate, which a writer's format may not run past.
    pub format_gate: Option<Arc<dyn FormatGate>>,
    /// The storage domain the database lives in, whose collection erases the ancestor copies its erases supersede.
    pub domain_storage: crate::domain::DomainStorage,
    /// The key of the database's lineage, which every iid it writes or reads is derived under.
    pub lineage_keys: rtdb_types::LineageKeys,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role {
    Follower,
    Writer(Epoch),
}

/// The Writer epoch this database appends under: the epoch its own seal of the head installed.
/// The keepers fence it; nothing here can renew it.
#[derive(Clone, Copy)]
struct WriterEpoch {
    epoch: Epoch,
}

#[derive(Clone, Copy)]
struct LogBudget {
    byte_limit: Option<u64>,
    retained_bytes: Option<u64>,
}

#[derive(Clone, Copy)]
enum LogAppend {
    Transaction,
    Control,
    Settlement,
    Flush,
}

impl LogAppend {
    fn limit(self, total: u64, reserve: u64) -> u64 {
        match self {
            Self::Transaction => total - total / 4,
            Self::Control => total - 3 * reserve,
            Self::Settlement => total - 2 * reserve,
            Self::Flush => total - reserve,
        }
    }
}

impl LogBudget {
    fn admit(self, bytes: u64, append: LogAppend) -> Result<()> {
        let exceeds_bytes = self.byte_limit.is_some_and(|total| {
            let limit = append.limit(total, (total / 16).min(4_096));
            let retained = self.retained_bytes.unwrap_or(match append {
                LogAppend::Transaction => total,
                _ => 0,
            });
            bytes > limit.saturating_sub(retained)
        });
        if exceeds_bytes {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/log-flush-pressure",
                "The retained log needs a flush cut before accepting another append"));
        }
        Ok(())
    }
}

struct Writer {
    writer_epoch: WriterEpoch,
    pipeline: TransactPipeline,
    /// The writer is its log's sequencer: every record it appends reserves its `Lsn` here.
    next: Lsn,
    acknowledged: Lsn,
    recovering: bool,
    flush_pressure: bool,
}

impl Writer {
    /// Reserves the next log position for a record that is not a decision (`Pin`, `Beacon`, …).
    fn reserve(&mut self) -> Result<Lsn> {
        let at = self.next;
        self.next = next(at)?;
        Ok(at)
    }

    /// The positions a decision takes from the next log position, with its terminal record's
    /// directly after it for a timed write.
    /// The log is dense, so these are taken only once the decision appends ([`Self::took`]).
    fn frame(&self, coordinates: LogCoordinates, timed: bool) -> Result<Frame> {
        let position = coordinates.position(self.next)?;
        if timed { Frame::timed(position) } else { Ok(Frame::at(position)) }
    }

    /// Takes `frame`'s positions if `decision` appends at them.
    fn took(&mut self, coordinates: LogCoordinates, frame: Frame, decision: &Decision) -> Result<()> {
        if let Decision::Append { position, .. } = decision {
            if *position != frame.position {
                return Err(Anomaly::fault("rtdb/transaction-order", "A decision appends at the position it was given"));
            }
            self.next = next(coordinates.lsn(frame.terminal.unwrap_or(frame.position))?)?;
        }
        Ok(())
    }
}

/// One serialized database: a writer when it was given a writer epoch, else a scratch reader.
pub struct MultiDatabase {
    options: MultiOptions,
    db_log: DbLog,
    /// `options.units`, as an object store.
    store: Arc<dyn ObjectStore>,
    /// The pool prefetch, queries and serving read the database's files through, over `store`.
    buffers: Arc<rtdb_storage::cache::BufferPool>,
    clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    /// The writer epoch this database was opened under; `None` for a scratch database, which never appends.
    writer_epoch: Option<WriterEpoch>,
    /// The head this database writes under, once `open_writer` installed it.
    seat: seat::Seating,
    /// The head register a reader's fresh reads query, once the control plane handed it over.
    fresh: Option<FreshProbe>,
    custody: custody::Custody,
    /// One per database, so each observation covers the ones before it.
    decision_clock: Arc<rtdb_tx::WitnessDecisionClock>,
    /// The interval the keepers witnessed at this database's newest append, which its seat takes.
    witnessed: Arc<rtdb_log::WitnessedTime>,
    /// Bound to the log each seating installs.
    keepers: Arc<rtdb_log::signed_time::SeatedKeeperWitness>,
    /// What timed and funded writes are decided on: `keepers`, unless the options replace it.
    time_witnesses: Arc<dyn rtdb_log::WitnessSource>,
    catalogs: Catalogs,
    flush_cut: FlushCut,
    /// The unpublished bytes admitted and not yet absorbed into a flush (§2.1).
    unpublished: Arc<UnpublishedBudget>,
    committed: Option<Committed>,
    /// Fails the next acknowledged entry's apply.
    #[cfg(test)]
    apply_fault: Option<Anomaly>,
    exact_mirror: Arc<std::sync::RwLock<Option<VerifiedExactState>>>,
    /// The erase ledgers of this database's lineage chain as last read, which every head it hands out reads under.
    ledger_reads: crate::domain::erase_ledger::LedgerReads,
    /// The oldest erase-ledger state that a version written into this database's files since its newest root was
    /// masked under: the next root's publish covers every erase newer than it.
    unrooted: Option<rtdb_maintenance::jobs::LedgerMark>,
    applied: tokio::sync::watch::Sender<u64>,
    writer: Option<Writer>,
    assigned_follower: Weak<()>,
    store_reads: store_hold::StoreReads,
    /// Set once the log moved backwards (`rtdb/log-regressed`). Every
    /// later catch-up refuses with it: nothing rebuilds a rewound log.
    regressed: Option<Anomaly>,
    /// A scratch database's lease on the root it installed last.
    /// Holds each cut's upload until a test releases a permit.
    #[cfg(test)]
    upload_gate: Option<Arc<tokio::sync::Semaphore>>,
    /// How many derived publications the pipeline's waiting slot holds.
    #[cfg(test)]
    waiting_held: Arc<std::sync::atomic::AtomicUsize>,
}

impl MultiDatabase {
    /// A database over `db_log`, through `DomainStorage`. It only reads until [`MultiDatabase::open_writer`] seats it.
    pub(crate) fn open(
        options: MultiOptions,
        db_log: DbLog,
        clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    ) -> Result<Self> {
        if options.drift_micros < 0 {
            return Err(Anomaly::incorrect("rtdb/invalid-clock-drift", "The clock drift bound is negative"));
        }
        let store = options.units.store();
        let buffers = Arc::new(rtdb_storage::cache::BufferPool::with_budget(Arc::clone(&store), Arc::clone(&options.buffer_budget)));
        let token_keys = Arc::new(StoredTokenKeys::new(
            Arc::clone(&store), format!("~rtdb-v1/{}", options.database.simple()), options.token_key_service.domain(), 1,
        ));
        let tokens = TokenAuthority::new(options.database, Arc::clone(options.token_key_service.service()), options.token_key_service.domain(), token_keys.clone())
            .with_custody_keys(Arc::clone(&options.custody_keys));
        let catalogs = Catalogs {
            store: Arc::clone(&store), cache: flush::page_cache(options.cache_bytes, &options.memory), memory: Arc::clone(&options.memory),
            fold_meta_limits: options.fold_meta_limits, lineage_keys: options.lineage_keys.clone(),
            successors: options.domain_storage.followed_successors(Arc::clone(&store), options.units.units().clone(), options.database),
            adapter_receipt_retention: options.adapter_receipt_retention,
        };
        let flush_cut = FlushCut::new(&options.limits, options.flush_max_age, Arc::clone(&options.memory));
        let unpublished = UnpublishedBudget::new(options.limits)?;
        let witnessed = Arc::new(rtdb_log::WitnessedTime::default());
        let keepers = Arc::new(rtdb_log::signed_time::SeatedKeeperWitness::default());
        let time_witnesses = options.time_witnesses.clone().unwrap_or_else(|| Arc::clone(&keepers) as Arc<dyn rtdb_log::WitnessSource>);
        let decision_clock = Arc::new(rtdb_tx::WitnessDecisionClock::new(Arc::clone(&time_witnesses), *options.database.as_bytes()));
        Ok(Self {
            db_log,
            options,
            store,
            buffers,
            clock,
            writer_epoch: None,
            seat: seat::Seating::Unseated,
            fresh: None,
            custody: custody::Custody::new(token_keys, tokens),
            decision_clock,
            witnessed,
            keepers,
            time_witnesses,
            catalogs,
            flush_cut,
            unpublished,
            committed: None,
            #[cfg(test)]
            apply_fault: None,
            exact_mirror: Arc::new(std::sync::RwLock::new(None)),
            ledger_reads: crate::domain::erase_ledger::LedgerReads::default(),
            unrooted: None,
            applied: tokio::sync::watch::channel(0).0,
            writer: None,
            assigned_follower: Weak::new(),
            store_reads: store_hold::StoreReads::default(),
            regressed: None,
            #[cfg(test)]
            upload_gate: None,
            #[cfg(test)]
            waiting_held: Arc::default(),
        })
    }

    /// Creates the database's token keys; idempotent. Its units' keys
    /// need no creating here: a publication creates its keyring, and the fork family's lineage key, at its first upload.
    pub(crate) async fn create_keys(&self) -> Result<()> {
        self.custody.create_keys(&self.options.token_key_service).await
    }

    pub fn retained_log_bytes(&self) -> Option<u64> {
        self.committed.as_ref().and_then(Committed::retained_bytes)
    }

    pub fn token_authority(&self) -> TokenAuthority { self.custody.tokens().clone() }

    /// Has compaction keep the versions superseded within the last `window` of system time in this database's
    /// current files, from the record this appends on; refuses a window past [`MAX_HISTORY_WINDOW`].
    pub async fn set_history_window(&mut self, window: Duration) -> Result<()> {
        let writer_epoch = self.authority()?;
        let micros = u64::try_from(window.as_micros()).unwrap_or(u64::MAX);
        let effect = FoldMetaEffect::SetHistoryWindow { micros };
        self.state().transactions.head().meta.apply(effect)?;
        self.append_control(writer_epoch, Record::HistoryWindow { micros }).await
    }

    /// The earliest system time from which an old-cut read is readable: the head image's folded history floor,
    /// [`rtdb_index::catalog::FoldImage::read_floor`], the same on the writer and on every follower that has applied
    /// as far.
    pub fn history_floor(&self) -> Timestamp { self.state().transactions.head().catalog.fold().read_floor() }

    /// How far back in system time this database keeps superseded versions in its current files, as of its head;
    /// zero keeps only what is current.
    pub fn history_window(&self) -> Duration { self.state().transactions.head().meta.retention().history_window() }

    /// Custody groups are keyed in the key home, by their fork family's lineage.
    pub fn with_row_custody(mut self) -> Result<Self> {
        self.custody.hold_rows();
        Ok(self)
    }

    pub fn supports_row_custody(&self) -> bool { self.custody.holds_rows() }

    pub fn database_id(&self) -> [u8; 16] {
        *self.options.database.as_bytes()
    }

    /// The pool serving reads the database's files through, confined to its fork family.
    pub fn buffers(&self) -> Arc<rtdb_storage::cache::BufferPool> {
        Arc::clone(&self.buffers)
    }

    pub fn role(&self) -> Role {
        self.writer
            .as_ref()
            .filter(|writer| !writer.recovering)
            .map_or(Role::Follower, |writer| Role::Writer(writer.writer_epoch.epoch))
    }

    fn install_writer(&mut self, writer_epoch: WriterEpoch) -> Result<()> {
        self.writer = Some(Writer {
            writer_epoch,
            pipeline: self.new_pipeline()?,
            next: next(self.state().head)?,
            acknowledged: self.state().head,
            recovering: false,
            flush_pressure: false,
        });
        Ok(())
    }

    async fn refuse_pending(&mut self, writer_epoch: WriterEpoch) -> Result<()> {
        if let Some(terminal) = self.state().transactions.recover_pending() {
            if self.writer.is_some() {
                self.withdraw_writer();
                return Err(no_writer());
            }
            // No writer is installed yet: the writer epoch this database was opened under is what authorises the terminal.
            if self.writer_epoch.is_none_or(|opened| opened.epoch != writer_epoch.epoch) {
                return Err(no_writer());
            }
            self.append_under(writer_epoch, envelope(terminal, self.state().coordinates)?).await?;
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
            // The receipt waits on the owed destroy alone; a retry of the request owes it again.
            let owed = self.owe_committed_revocations().await;
            // A failed destroy of the key is retried by the due item `revoke_custody_keys` arms, and by collection.
            if let Err(error) = self.revoke_custody_keys().await {
                tracing::warn!(db_id = %self.options.database, %error, "A revoked custody group's key was not destroyed yet");
            }
            self.arm_obligations().await;
            owed?;
        }
        self.project_receipt(result?, scope).await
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
            .custody
            .tokens()
            .verify_claims_in(request.claims(), scope.map(|scope| scope.labels))
            .await;
        let planned = match self.decide_one(request, scope, &claims).await {
            Err(error) if error.code == rtdb_index::fold_meta::UNIT_UNREADABLE => {
                self.follow_successors().await?;
                // A key an ancestor's erase or revocation removed while this writer's read of its mark was leased.
                self.refresh_ledgers_now().await?;
                self.decide_one(request, scope, &claims).await?
            }
            planned => planned?,
        };
        let write = match planned {
            Planned::Answer(receipt) => return self.complete_erase_receipt(receipt, scope).await,
            Planned::Append(write) => write,
        };
        let writer_epoch = self.authority()?;
        let original = write.at;
        let (upper, receipts) = self.commit_one(writer_epoch, write).await?;
        // Before `complete_erase_receipt` arms the receipt.
        if request.uses_erasure() {
            self.write_owed_ledger_entry(self.state().coordinates.position(original)?).await?;
            // A cut older than the erase hides its rows only through the ledger, so its reads take the entry before
            // the erase is acknowledged.
            self.refresh_ledgers().await?;
            self.publish_exact_mirror();
        }
        if request.window.before.is_none() {
            let receipt = receipt_for(receipts, self.state().coordinates.position(original)?, &request.key)?;
            return self.complete_erase_receipt(receipt, scope).await;
        }
        let (terminal, _) = self
            .decide_terminal(writer_epoch, original, upper)
            .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
        let position = terminal.at;
        let (_, receipts) = self.commit_one(writer_epoch, terminal).await?;
        let receipt = receipt_for(receipts, self.state().coordinates.position(position)?, &request.key)?;
        self.complete_erase_receipt(receipt, scope).await
    }

    pub async fn original_custody_receipt(&mut self, key: &[u8], basis: Basis) -> Result<Receipt> {
        self.refresh().await?;
        Ok(self.durable_lookup(BTreeSet::new(), |state, set| state.original_custody_receipt(set, key, None, basis)).await?.0)
    }

    pub async fn store_writer_handoff_receipt(&mut self, handoff: StoreWriterHandoff) -> Result<Receipt> {
        self.confirm_fresh_read().await?;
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
        self.project_receipt(receipt, scope).await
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

    async fn project_receipt(
        &self,
        receipt: Receipt,
        scope: Option<ScopedTransact<'_>>,
    ) -> Result<Receipt> {
        match scope {
            Some(scope) => rtdb_replication::project_scoped_receipt(
                self.durable_transactions().head(), &self.buffers, &self.options.memory, receipt, scope.labels,
            ).await,
            None => Ok(receipt),
        }
    }

    /// How work in flight on this database is held to the erases acknowledged since it opened: the cell's `T_INFLIGHT`,
    /// which an erase records when its entry is written, and the keeper witnesses its deadlines are judged by.
    pub fn erase_inflight(&self) -> (rtdb_index::erase_inflight::EraseInflight, Arc<dyn rtdb_log::WitnessSource>) {
        (self.options.erase_inflight, Arc::clone(&self.time_witnesses))
    }

    /// The `T_INFLIGHT` this database's erase at `position` recorded, which its receipt states; the cell's bound now
    /// for one whose entry is not written yet, which has answered no receipt.
    pub async fn recorded_inflight(&self, position: u64) -> Result<rtdb_index::erase_inflight::EraseInflight> {
        let (store, domain, database) = (self.store.as_ref(), self.options.domain.as_str(), self.options.database);
        // A timed erase's receipt follows its record by one position.
        for at in [position, position.saturating_sub(1)] {
            if let Some(entry) = crate::domain::erase_ledger::written_entry(store, domain, database, at).await? {
                return entry.inflight();
            }
        }
        Ok(self.options.erase_inflight)
    }

    /// The applied head: the live index over the current catalog, and the fold metadata.
    /// A cheap clone, read without refreshing; call `head_at` or `watch_applied` for freshness.
    pub fn head(&self) -> HeadState {
        let head = match &self.committed {
            Some(_) => self.durable_transactions().head().clone(),
            None => crate::head::empty(self.options.database, &self.catalogs),
        };
        self.masked(&head)
    }

    /// `head` reading under the lineage erasures as last read, and re-reading its ancestors' masking once afresh for a
    /// key they do not explain.
    fn masked(&self, head: &HeadState) -> HeadState {
        let head = head.with_lineage_erasures(self.ledger_reads.current());
        let (Some(marks), Some(ledgers), Some(revocations)) =
            (self.options.domain_storage.masking_marks(), self.ledger_reads.read_mark(), self.ledger_reads.revocation_mark())
        else { return head };
        head.with_remask(Arc::new(crate::domain::erase_ledger::AncestorRemask {
            store: Arc::clone(&self.store), marks, own: self.options.database, ledgers, revocations,
            limit: self.options.erase_ledger_bytes,
        }))
    }

    /// Records that versions masked under `mark` now sit in this database's files, unrooted until its next publish.
    pub(crate) fn masked_under(&mut self, mark: &rtdb_maintenance::jobs::LedgerMark) {
        self.unrooted = Some(match self.unrooted.take() {
            Some(unrooted) => unrooted.earliest(mark),
            None => mark.clone(),
        });
    }

    /// Covers this database's newest root for every erase of its chain newer than what its unrooted versions were
    /// masked under: an entry written while a cut uploaded, or after a job was planned, is run by this writer for its
    /// own new root, since the issuer's Erasure timer does not know the root exists.
    ///
    /// An issuer whose run fails gets an Erasure due item, due now, so that its job runs again without waiting for the
    /// issuer's own next pass; where none can be armed, the mark is kept for this writer's next root.
    pub(crate) async fn cover_unrooted(&mut self) -> Result<()> {
        let Some(mark) = self.unrooted.take() else { return Ok(()) };
        let ancestors = self.state().transactions.head().meta.lineage().ancestors().iter()
            .map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect();
        let chain = match self.options.domain_storage.chain_of(self.options.database, ancestors).await {
            Ok(chain) => chain,
            Err(error) => {
                self.unrooted = Some(mark);
                return Err(error);
            }
        };
        let mut failed = None;
        for issuer in chain {
            let ran = async {
                let newest = crate::domain::erase_ledger::listed(self.store.as_ref(), &self.options.domain, issuer).await?.last().copied();
                if newest > mark.newest(*issuer.as_bytes()) {
                    self.options.domain_storage.run_erasures(issuer).await?;
                }
                Ok::<_, Anomaly>(())
            }.await;
            if let Err(error) = ran {
                if !self.arm_erasure(issuer).await {
                    self.unrooted = Some(mark.clone());
                }
                failed.get_or_insert(error);
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// Arms an Erasure due item for `issuer`, due now: its erase job runs on the pool's next timer pass. Answers
    /// whether the control plane holds it.
    async fn arm_erasure(&self, issuer: Uuid) -> bool {
        let Some(sink) = self.options.obligation_sink.clone() else { return false };
        let set = ObligationSet { through: 0, obligations: vec![Obligation { at: (self.clock)(), reason: ObligationReason::Erase }] };
        match sink.arm(issuer, &set).await {
            Ok(()) => true,
            Err(error) => {
                tracing::error!(code = %error.code, %issuer, database = %self.options.database,
                    "An erase job that failed for this database's root could not be re-armed");
                false
            }
        }
    }

    /// Re-reads the erase ledgers of this database's lineage chain, those of its ancestors and of the lost database ids
    /// it succeeds, whose entries issued after the fork still cover it: what a fresh read and a flush cut start from.
    /// An ancestor's masking reaches it within [`rtdb_storage::sealing::keyrings::L_KEY`].
    pub(crate) async fn refresh_ledgers(&mut self) -> Result<()> {
        self.refresh_ledgers_reading(crate::domain::erase_ledger::AncestorMarks::Leased).await
    }

    /// [`Self::refresh_ledgers`], reading every ancestor's masking mark afresh: what a flush cut, a root and a due
    /// item's pass read, so that no object written holds a version an acknowledged erase hides.
    pub(crate) async fn refresh_ledgers_now(&mut self) -> Result<()> {
        self.refresh_ledgers_reading(crate::domain::erase_ledger::AncestorMarks::Fresh).await
    }

    async fn refresh_ledgers_reading(&mut self, ancestor_marks: crate::domain::erase_ledger::AncestorMarks) -> Result<()> {
        let ancestors = self.committed.as_ref().map(|state| state.transactions.head().meta.lineage().ancestors().iter()
            .map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect()).unwrap_or_default();
        let chain = self.options.domain_storage.chain_of(self.options.database, ancestors).await?;
        let marks = self.options.domain_storage.masking_marks();
        let resolver = self.predicate_resolver();
        let erasures = self.ledger_reads.refresh(
            self.store.as_ref(), &self.options.domain, self.options.database, &chain, self.options.erase_ledger_bytes, marks.as_ref(),
            ancestor_marks, resolver.as_ref().map(|resolver| resolver as &dyn crate::domain::erase_ledger::PredicateResolver),
        ).await?;
        if let Some(writer) = self.writer.as_mut() {
            writer.pipeline.set_lineage_erasures(erasures);
        }
        self.publish_exact_mirror();
        Ok(())
    }

    /// The head as of `at` (§2.8): the current catalog under the system-time cap of `at`, after replaying at least to its basis.
    pub async fn head_at(&mut self, at: Cut) -> Result<HeadState> {
        if at.basis.database_id() != self.database_id() {
            return Err(Anomaly::incorrect("rtdb/foreign-basis", "The basis belongs to another database id"));
        }
        self.refresh().await?;
        let head = self.durable_transactions().head();
        if at.basis > head.cut().basis {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/change-basis-ahead",
                "The requested basis has not applied"));
        }
        Ok(self.masked(&HeadState {
            snapshot: head.snapshot.clone().with_system_time_cap(Some(at.system_time))?,
            catalog: Arc::clone(&head.catalog),
            meta: Arc::clone(&head.meta),
        }))
    }

    /// Settles what a previous writer left pending, installs this database's writer at the head and appends `first`
    /// as its first record, then raises the format floor, finishes a pending erasure and destroys revoked custody keys.
    /// Registering under the new writer epoch ends every earlier one, so it collects what an earlier writer epoch uploaded and left
    /// unpublished (IDEAL §5), when one has left a tag.
    async fn start_writer(&mut self, writer_epoch: WriterEpoch, first: Option<Record>) -> Result<()> {
        self.refuse_pending(writer_epoch).await?;
        self.install_writer(writer_epoch)?;
        let started = async {
            if let Some(first) = first {
                self.append_control(writer_epoch, first).await?;
            }
            self.register_roots(writer_epoch, None).await?;
            if crate::domain::tags::any_before(self.store.as_ref(), self.options.database, writer_epoch.epoch.0).await? {
                self.collect_or_warn().await;
            }
            self.raise_format_floor(writer_epoch).await?;
            self.finish_pending_erasure().await?;
            self.revoke_custody_keys().await.map(drop)
        }.await;
        if started.is_err() {
            self.withdraw_writer();
        }
        started
    }

    /// A lock-free mirror of the committed head, for reads that need not confirm the writer's epoch.
    pub fn exact_mirror(&self) -> ExactQuorumMirror {
        ExactQuorumMirror {
            fresh: self.fresh.clone(),
            snapshot: Arc::clone(&self.exact_mirror),
            listing: LedgerListing {
                store: Arc::clone(&self.store), domain: self.options.domain.clone(), marks: self.options.domain_storage.masking_marks(),
                database: self.options.database,
            },
        }
    }

    pub(crate) fn clear_exact_mirror(&self) {
        *self.exact_mirror.write().unwrap_or_else(|e| e.into_inner()) = None;
    }

    fn publish_exact_mirror(&self) {
        let next = self.committed.as_ref().map(|state| VerifiedExactState {
            database_id: self.database_id(),
            head: self.masked(self.durable_transactions().head()),
            root: self.job_root(),
            committed_head: state.head.0,
            ledgers: self.ledger_reads.read_mark(),
            revocations: self.ledger_reads.revocation_mark(),
        });
        *self.exact_mirror.write().unwrap_or_else(|e| e.into_inner()) = next;
    }

    pub async fn assign_follower(&mut self, owner: &Arc<()>) -> Result<()> {
        if self.writer.is_some() || self.writer_epoch.is_some() || self.assigned_follower.strong_count() != 0 {
            return Err(follower_unavailable());
        }
        self.refresh().await?;
        self.assigned_follower = Arc::downgrade(owner);
        Ok(())
    }

    /// The assigned follower's applied head.
    pub fn follower_head(&self, owner: &Arc<()>) -> Result<HeadState> {
        let state = self.follower_state(owner)?;
        Ok(self.masked(state.transactions.head()))
    }

    pub async fn check_follower_store_basis(&self, owner: &Arc<()>, basis: Basis, ranges: &[KeyRange]) -> Result<()> {
        self.follower_state(owner)?.require_retained_store_delivery(&self.db_log, &self.buffers, basis, basis, ranges).await
    }

    /// The final byte reply must still admit its oldest consulted basis.
    pub async fn check_local_store_basis(&mut self, basis: Basis, ranges: &[KeyRange], turn: Option<&StoreReadTurn>) -> Result<()> {
        self.refresh().await?;
        if basis.database_id() != self.database_id() {
            return Err(Anomaly::incorrect("rtdb/foreign-basis", "The basis belongs to another database id"));
        }
        let turn = turn.ok_or_else(store_hold::stale_read_turn)?;
        self.store_retention().require_local_store_turn(basis, turn).await?;
        let state = self.state();
        state.require_retained_store_delivery(&self.db_log, &self.buffers, turn.retained_from(), basis, ranges).await?;
        turn.require_unexpired(self.keeper_time().await?.upper.0)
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

    /// Watches the log position this database has applied, and the log past it.
    pub fn watch_applied(&self) -> AppliedWatch {
        AppliedWatch { applied: self.applied.subscribe(), db_log: self.db_log.clone() }
    }

    fn log_budget(&self) -> LogBudget {
        let state = self.state();
        LogBudget {
            byte_limit: self.db_log.quota_bytes(),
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
    /// and what admission reserved for batches still applying. The quantity admission counts against the unpublished
    /// budget.
    pub fn unflushed_bytes(&self) -> u64 {
        self.unpublished.unpublished()
    }

    /// The parent this database succeeds as a declared loss, from the marker its `ForkRoot` set in its fold: it serves
    /// only once the parent's checked `End` names it as its lost successor.
    pub fn lost_parent(&self) -> Option<Uuid> {
        self.committed.as_ref()?.transactions.head().meta.lineage().succeeds_loss().map(Uuid::from_bytes)
    }

    fn install_committed(&mut self, state: Committed) {
        let head = state.head.0;
        self.applied.send_if_modified(|applied| std::mem::replace(applied, head) != head);
        self.unpublished.set_live(state.transactions.head().live().live_batch_bytes());
        self.committed = Some(state);
        self.publish_exact_mirror();
    }

    /// The number this database's log is traced under: its database id.
    pub fn log_number(&self) -> u128 {
        self.db_log.number()
    }

    /// Why this database refuses to catch up again, once its log moved backwards; nothing rebuilds a rewound log.
    pub fn failure(&self) -> Option<&Anomaly> {
        self.regressed.as_ref()
    }

    pub fn retained_floor(&self) -> Option<Lsn> {
        self.committed.as_ref().map(|state| state.floor)
    }

    /// Appends `record` under `writer_epoch`, without checking that `writer_epoch`'s writer is installed.
    async fn append_under(&mut self, writer_epoch: WriterEpoch, record: Record) -> Result<Option<Receipt>> {
        let at = next(self.state().head)?;
        let mut entry = Entry {
            epoch: writer_epoch.epoch,
            record,
            witnessed: Vec::new(),
        };
        let encoded = self.db_log.encode(at, &mut entry, None)?;
        let tail: [u8; 32] = Sha256::digest(&encoded.bytes).into();
        let charge = retained_charge(encoded.bytes.len());
        self.log_budget().admit(charge, LogAppend::Settlement)?;
        match self.db_log.append(vec![(at, encoded)]).await {
            Ok(head) if head == at => {}
            Ok(_) => {
                self.writer = None;
                self.committed = None;
                self.clear_exact_mirror();
                return Err(Anomaly::fault(
                    "rtdb/log-position",
                    "The append acknowledged a different position",
                ));
            }
            Err(error) => return Err(self.mutation_failed(error)),
        };
        if rtdb_metrics::dst_trace::enabled()
            && let Some((original_position, outcome)) = terminal_outcome(&entry.record)
        {
            rtdb_metrics::dst_trace::record("log_terminal", || serde_json::json!({
                "stream_id": format!("{:032x}", self.log_number()), "epoch": writer_epoch.epoch.0,
                "position": at.0, "payload_sha256": rtdb_metrics::dst_trace::hex(&tail),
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
        Ok(receipt)
    }

    /// Settles what the writer left pending and withdraws it. The control plane ends the writer epoch afterwards; this
    /// database appends nothing more under it.
    pub async fn shutdown_writer(&mut self) -> Result<()> {
        let result = async {
            let Ok(writer_epoch) = self.authority() else { return Ok(()) };
            self.refuse_pending(writer_epoch).await?;
            self.finish_pending_erasure().await
        }.await;
        self.writer_epoch = None;
        self.withdraw_writer();
        result
    }

    /// Whether the witness of this writer's newest append has waited `beta` with no append to fold it into.
    pub fn witness_beacon_due(&self, beta: std::time::Duration) -> bool {
        self.writer.is_some() && self.witnessed.beacon_due(beta)
    }

    /// Appends a `Beacon`, whose signed header folds the witness of this writer's newest append, so an "after T" action
    /// does not wait on the next write for its interval to be in the log.
    pub async fn witness_beacon(&mut self) -> Result<()> {
        let writer_epoch = self.authority()?;
        self.append_control(writer_epoch, Record::Beacon).await
    }

    async fn append_control(&mut self, writer_epoch: WriterEpoch, record: Record) -> Result<()> {
        Box::pin(async move {
        let write = self.reserve_control(writer_epoch, record)?;
        self.commit_one(writer_epoch, write).await?;
        Ok(())
        }).await
    }

    fn reserve_control(&mut self, writer_epoch: WriterEpoch, record: Record) -> Result<Append> {
        self.authority()?;
        let at = self.writer.as_mut().ok_or_else(no_writer)?.reserve()?;
        Ok(Append {
            at,
            admit_before: None,
            _admission: None,
            settled: None,
            entry: Entry {
                epoch: writer_epoch.epoch,
                record,
                witnessed: Vec::new(),
            },
        })
    }

    fn mutation_failed(&mut self, error: DbLogError) -> Anomaly {
        if matches!(error, DbLogError::Fenced | DbLogError::Unauthorized | DbLogError::Ended { .. }) {
            self.writer_epoch = None;
        }
        if matches!(error, DbLogError::Fenced | DbLogError::Unauthorized | DbLogError::Ended { .. }
            | DbLogError::Conflict { .. } | DbLogError::Unavailable)
        {
            self.withdraw_writer();
        }
        db_log_error(error)
    }

    pub async fn refresh(&mut self) -> Result<()> {
        Box::pin(async move {
        // Opened from a Cold head with no seat: its root is its whole state, and there is no tail to ask the log for.
        if self.db_log.seat().is_none() && self.committed.is_some() {
            return self.refresh_ledgers().await;
        }
        match self.replay(None).await {
            // A successor fenced the seat: this database keeps the prefix it has and no longer writes.
            Err(error) if error.code == "rtdb/writer-fenced" && self.committed.is_some() => {
                self.writer_epoch = None;
                self.withdraw_writer();
            }
            replayed => replayed?,
        }
        self.refresh_ledgers().await?;
        if self.writer.as_ref().is_some_and(|writer| self.state().epoch > writer.writer_epoch.epoch) {
            self.writer_epoch = None;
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
        if let Some(regressed) = &self.regressed {
            return Err(regressed.clone());
        }
        if end.is_none()
            && self.writer.as_ref().is_some_and(|writer| !writer.recovering)
            && let Some(state) = &self.committed
        {
            match IoRegion::in_class(IoClass::Foreground, state.verify_unchanged_head(&self.db_log)).await {
                Ok(true) => return Ok(()),
                Ok(false) => (),
                Err(error) if error.code == "rtdb/log-regressed" => return Err(self.fail_regressed(error)),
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
                Some(end) => Committed::read_through(&self.db_log, &self.catalogs, end, previous).await,
                None => Committed::read_head(&self.db_log, &self.catalogs, previous).await,
            }
        };
        let result = IoRegion::in_class(class, replay).await;
        self.writer = writer;
        let replayed = match result {
            Ok(replayed) => replayed,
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

    /// Records that the log moved backwards, withdraws the writer and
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
    fn authority(&self) -> Result<WriterEpoch> {
        if let Some(writer) = self.writer.as_ref().filter(|writer| !writer.recovering) {
            return Ok(writer.writer_epoch);
        }
        tracing::debug!(database = %self.options.database, caller = %std::panic::Location::caller(),
            local_epoch = ?self.writer.as_ref().map(|writer| writer.writer_epoch.epoch),
            log_epoch = ?self.committed.as_ref().map(|state| state.epoch),
            recovering = self.writer.as_ref().is_some_and(|writer| writer.recovering), "Log writer refused authority");
        Err(no_writer())
    }

    /// An admitted operation continues only while the writer it was admitted under is still this database's writer.
    fn require_authority(&mut self, writer_epoch: WriterEpoch) -> Result<()> {
        if self.writer.as_ref().is_none_or(|writer| writer.writer_epoch.epoch != writer_epoch.epoch) {
            return Err(no_writer());
        }
        Ok(())
    }

    /// Keeper-witnessed time, asked after this call began: an after-T judgement needs `lower >= T`, a before-T one
    /// `upper < T`.
    async fn keeper_time(&self) -> Result<rtdb_log::SignedTime> {
        let seat = self.db_log.seat().ok_or_else(no_writer)?;
        let keepers = rtdb_log::KeeperWitness::new(&seat.log);
        rtdb_log::signed_time::fresh(&keepers).await
    }
}

fn terminal_outcome(record: &Record) -> Option<(u64, &'static str)> {
    match record {
        Record::Settle { tx_lsn } => Some((*tx_lsn, "settled")),
        Record::Refuse { tx_lsn } => Some((*tx_lsn, "refused")),
        _ => None,
    }
}

fn envelope(record: TransactionRecord, coordinates: LogCoordinates) -> Result<Record> {
    Ok(match record {
        TransactionRecord::Tx(_) => Record::Tx {
            payload: record.encode()?.to_vec(),
            objects: Vec::new(),
        },
        TransactionRecord::Settle { tx_lsn } => Record::Settle { tx_lsn: coordinates.lsn(tx_lsn)?.0 },
        TransactionRecord::Refuse { tx_lsn } => Record::Refuse { tx_lsn: coordinates.lsn(tx_lsn)?.0 },
    })
}

fn no_writer() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb/no-writer",
        "This node has no active writer epoch",
    ).with_kind(rtdb_types::AnomalyKind::NoWriter)
}

fn follower_unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/follower-unavailable", "An exclusive local Multi follower is required")
}

fn erasure_pending() -> Anomaly {
    Anomaly::new(AnomalyCategory::Busy, "rtdb/erasure-pending", "The erase receipt is waiting for its erase-ledger entry")
}

fn missing_receipt() -> Anomaly {
    Anomaly::fault(
        "rtdb/missing-receipt",
        "The committed transaction did not produce a receipt",
    )
}

#[cfg(test)]
mod tests;
