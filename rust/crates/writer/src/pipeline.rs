use rtdb_unit_store::unit_store::UnitStore;
use rtdb_log::AppliedWatch;
use rtdb_log::no_writer;
use crate::exact_mirror::{ExactQuorumMirror, VerifiedExactState};
use std::{sync::Arc, time::Duration};

use rtdb_keys::tokens::TokenKeyRing;
use {rtdb_keys::database_keys::DatabaseKeys, rtdb_unit_store::crypt::{token_keys::StoredTokenKeys, tokens::StoredTokenKeyRing}};
use rtdb_format::log_record::ContinuingRecord as Record;
use rtdb_fold_persisted::head::HeadState;
use rtdb_catalog::{Limits, UnpublishedBudget};
use logkeeper_contract::{Lsn, Refusal};
use rtdb_tx::transact::{TransactState, TransactionRecord};
use crate::speculation::SpeculativeHead;
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp, coord::Version}, rtdb_budget::memory::MemoryBudget};
use uuid::Uuid;

use {rtdb_value::coord::WriterEpoch, rtdb_log::segment_log::{SegmentLog, segment_log_error, next}};

use rtdb_fold_persisted::catalog::roots::Catalogs;

use rtdb_log::segment_log::Entry;
use rtdb_history::frame_header::FrameCoordinates;
use rtdb_tx::replay::Committed;

mod admission;
pub mod fences;
mod flow;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod log_budget;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod log_headroom;
mod log_pressure;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pipeline_step;
pub mod flush;
pub mod floor_raise;
mod grant;
pub(crate) use grant::ReportedEquivocation;
pub use grant::{Drained, EquivocationRecorder, EquivocationReport, Narrowing, ScopeRef, SeatGrant, WriterAdmission, retired_suspension};
mod lineage_masks;
pub mod erasure;
mod bound_reclaim;
mod bound_seed;
pub mod expiry;
pub use adapter_submit::EraseSite;
pub(crate) mod fork;
pub mod adapter_submit;
pub mod cut_evidence;
mod kept_evidence;
mod recent_frames;
mod outgrown_text;
pub mod backup;
pub mod restore;
pub(crate) mod seat;
pub use seat::Roll;
mod park;
pub use park::{CertifyPark, ColdParked, FencedForMove, MoveBasis, MoveCut, ParkControl, ParkImage};
mod fresh;
pub use fresh::ReadIndex;
#[cfg(test)]
pub(crate) mod test_support;
pub mod writer;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sequencer;
pub mod turns;
pub mod read_pins;
use sequencer::{Grant, Sequencer};
pub mod suspension;
mod quarantine;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod receipt_evidence;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod refresh;
mod replay;
pub use flush::Parked;
use flush::FlushCut;
use log_budget::{LogAppend, LogBudget, Short};
pub use flush::page_cache;
pub use writer::{PlannedPublisher, RegionExposure, WriterHandle, WriterStatus};

/// How long an adapter receipt answers a retry in a deployment that names none
/// (`WriterOptions::adapter_receipt_retention`), as long as the lifecycle's retry keys.
pub const DEFAULT_ADAPTER_RECEIPT_RETENTION: Duration = rtdb_tx::transact::ADAPTER_RECEIPT_RETENTION;

/// The legal erasure bound a deployment that names none runs with (`WriterOptions::legal_erasure_bound`): 30 days.
pub const DEFAULT_LEGAL_ERASURE_BOUND: Duration = rtdb_history::erasure_time::LEGAL_ERASURE_BOUND;

/// The memory a deployment that names none lets the erases of one database fill (`WriterOptions::erase_ledger_bytes`): about
/// 150,000 erases of a unit of its own that carried one row of one version, or 700,000 more versions of rows already counted.
pub const DEFAULT_ERASE_LEDGER_BYTES: u64 = 256 << 20;

/// The data and search-run pages one erase job pass reads for its audit in a deployment that names none
/// (`rtdb_erasure::ErasureOptions::erase_audit_pages`).
pub const DEFAULT_ERASE_AUDIT_PAGES: usize = 16_384;

pub struct WriterOptions {
    pub head_extension: &'static dyn rtdb_fold_persisted::HeadExtension,
    pub monotonic: Arc<dyn logkeeper_contract::effects::Monotonic>,
    pub wall: Arc<dyn logkeeper_contract::effects::WallClock>,
    pub database: Uuid,
    /// The bounds of this database's writer memory (bounded-writer-cutover §1).
    pub limits: Limits,
    /// Durable bytes of open staged publications allowed for this database.
    pub staging_stock_bytes: u64,
    pub reservation_policy: crate::ReservationPolicy,
    /// The caps on the fold metadata's maps.
    pub fold_meta_limits: rtdb_fold_persisted::meta::HeadLimits,
    /// The oldest a live batch may grow before a flush cut writes it out.
    pub flush_max_age: Duration,
    /// The node budget the flush and the prefetched read sets charge.
    pub memory: Arc<MemoryBudget>,
    /// The execution memory of the whole node, which pays for the ledgers the database reads under and for the root pages
    /// that its opened heads keep. They take none of the
    /// database's fair share of it, which a node with many databases makes far smaller than the ledgers may be.
    pub ledger_memory: Arc<MemoryBudget>,
    /// The node budget the database's buffer pool, over `units`, shares with every other database's.
    pub buffer_budget: Arc<rtdb_read_tiers::cache::CacheBudget>,
    /// The domain's key service narrowed to this database, which holds its token keys.
    pub token_key_service: DatabaseKeys,
    /// The bytes of memory that new erases may fill with the ledgers of this database's lineage chain, counted at
    /// [`erase_ledger::SUBJECT_BYTES`](rtdb_erase_ledger::erase_ledger::SUBJECT_BYTES) for each subject. An erase that would
    /// lead above it is refused `Overloaded{erase}` before it is recorded (`LedgerRoom`). Reads go on above it.
    pub erase_ledger_bytes: u64,
    pub hold_lease: Duration,
    /// How long an adapter receipt answers a retry, by the keeper-witnessed lower bound on now; the database's readable
    /// history window caps it.
    pub adapter_receipt_retention: Duration,
    /// `domainStorage.legalErasureBound`: how long after an erase's admission every version of its units may remain in the
    /// database's data and derived files. The decision of an erase stamps its receipt with the deadline of this bound in force
    /// at its commit, which its ledger entry then holds; a later change of the setting never moves it (SHARD-v2 §5.1 K11).
    pub legal_erasure_bound: Duration,
    /// `T_INFLIGHT`: past an erase's admission time plus this, work whose masks miss the erase is refused
    /// `rtdb/erased-since-basis`; the erase's receipt states it.
    pub erase_inflight: rtdb_fold_core::erasure::EraseInflight,
    /// The domain's units confined to the database's fork family, which every read the database makes goes through
    /// and a writer seals its publications under.
    pub units: rtdb_unit_store::unit_store::LineageStore,
    /// The storage domain, whose objects the database's erase ledger is named under.
    pub domain: String,
    /// The writer's sole upward call to report its whole `DueSet` as of a `ReportPosition` and arm row deadlines (Pass C §1.4, T16, Amendment 7).
    pub due_reporter: Option<Arc<dyn crate::due::DueReporter>>,
    /// The catalog page cache the domain's databases share on this node.
    pub page_cache: Arc<rtdb_fold_persisted::catalog::PageCache>,
    /// The successors the domain's erase jobs recorded, which the database's heads read its files through.
    pub successors: Arc<dyn rtdb_maintenance::jobs::SuccessorSource>,
    /// Where the writer advances the database's masking mark, which its descendants read in place of its ledgers;
    /// with `None` no erase commits, and a chain that ever erased is not read.
    pub masking_marks: Option<rtdb_erase_ledger::erase_ledger::MaskingMarks>,
    /// The database's census read fence, which the writer honours when attached.
    pub census_fence_reader: Option<Arc<dyn crate::CensusFenceReader>>,
    /// Where the writer stages Amendment 7 row-deadline index pages, when attached.
    pub row_deadline_store: Option<rtdb_row_deadlines::DeadlineStore>,
    pub fence_registers: Option<Arc<dyn fences::FenceRegisters>>,
    pub principal_revocations: Option<Arc<dyn fences::PrincipalRevocationReader>>,
    /// The cell's grant-root observation the firing gate re-authorizes a gated reaction arm's sources against. Without it
    /// every gated arm withholds: the gate fails closed.
    pub firing_authority: Option<Arc<dyn writer::firing_gate::FiringAuthority>>,
    /// Where the writer makes an equivocation durable before it answers. Without it the report waits for the acting cell.
    pub equivocations: Option<Arc<dyn EquivocationRecorder>>,
    /// The operator's records of destroyed keeper stores. A segment that no keeper can return is dropped without its records.
    pub destroyed_stores: Arc<dyn rtdb_log::unread::DestroyedStores>,
    /// The hosted resolver used to construct the owner database runtime.
    /// The node's reclaim incident counters.
    pub incidents: Arc<dyn rtdb_observe::IncidentSink>,
    /// Where the writer tells the sizes of each root it writes.
    pub root_sizes: Arc<crate::root_sizes::DatabaseRootSizes>,
    /// The domain's roots, which the writer remembers fork parents' roots in for Logkeeper's `RootFetch`.
    pub parent_roots: Arc<rtdb_fold_persisted::durable_roots::ParentRoots>,
    /// The domain's objects across every fork family, unconfined: lineage birth records and the erase ledgers of the
    /// database's lineage chain are read from them.
    pub domain_objects: Arc<UnitStore>,
    /// The record keys of the domain's databases, which fork filters are staged and opened under.
    pub record_keys: crate::DomainRecordKeys,
    /// The domain's collection and erase passes, as the writer asks for them.
    pub reclaim: Arc<dyn crate::reclaim::WriterReclaim>,
    /// The key of the database's lineage, which every iid it writes or reads is derived under.
    pub lineage_keys: rtdb_keys::lineage::LineageKeys,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role {
    Follower,
    Writer(WriterEpoch),
}

pub use rtdb_log::AppendAuthority;

impl LogBudget {
    /// The budget once a group of these `charges` is appended. The caller keeps it only when the group was prepared.
    fn admit(self, mut charges: impl Iterator<Item = u64>, append: LogAppend) -> Result<Self> {
        let bytes = charges.try_fold(0u64, u64::checked_add);
        let past = cut_evidence::spent_past_limit(self.evidence_has_room, append.erasures(), self.erasures_past_limit);
        self.taking(bytes, past, append).map_err(|short| match short {
            Short::Log => Anomaly::from_code(crate::errors::LOG_FLUSH_PRESSURE,
                "The retained log needs a flush cut before accepting another append"),
            Short::Evidence => Anomaly::from_code(crate::errors::EVIDENCE_FULL,
                "The evidence kept for retries below the history floor is at its limit until the oldest of it expires"),
        })
    }
}

#[test]
fn log_headroom_charges_exactly_the_sealed_members_under_the_class_ceiling() {
    let budget = LogBudget { byte_limit: Some(100), retained_bytes: 40, crowded: false, evidence_has_room: true, erasures_past_limit: 0 };
    let next = budget.admit([10, 20].into_iter(), LogAppend::Client).unwrap();
    assert_eq!(next.retained_bytes, 70);
    assert_eq!(budget.admit([10, 25].into_iter(), LogAppend::Client).unwrap().retained_bytes, 75);
    assert!(budget.admit([10, 26].into_iter(), LogAppend::Client).is_err());
    assert!(next.admit([6].into_iter(), LogAppend::Client).is_err());
    assert_eq!(next.admit([5].into_iter(), LogAppend::Client).unwrap().retained_bytes, 75);
    assert_eq!(next.admit([6].into_iter(), LogAppend::Control).unwrap().retained_bytes, 76);
    assert!(budget.admit([u64::MAX, 1].into_iter(), LogAppend::Client).is_err());
    let unlimited = LogBudget { byte_limit: None, ..budget };
    assert_eq!(unlimited.admit([1].into_iter(), LogAppend::Client).unwrap().retained_bytes, 41);
    let full = LogBudget { byte_limit: None, retained_bytes: u64::MAX, crowded: false, evidence_has_room: true, erasures_past_limit: 0 };
    assert!(full.admit([1].into_iter(), LogAppend::Flush).is_err());
    let largest = LogBudget { byte_limit: Some(u64::MAX), retained_bytes: 0, crowded: false, evidence_has_room: true, erasures_past_limit: 0 };
    let ceiling = log_headroom::limit(u64::MAX, LogAppend::Client.rung());
    assert_eq!(largest.admit([ceiling].into_iter(), LogAppend::Client).unwrap().retained_bytes, ceiling);
    assert!(largest.admit([ceiling, 1].into_iter(), LogAppend::Client).is_err());
    assert!(largest.admit([u64::MAX, u64::MAX].into_iter(), LogAppend::Flush).is_err());
}

#[test]
fn crowded_keepers_refuse_only_what_can_wait() {
    let crowded = LogBudget { byte_limit: Some(1 << 20), retained_bytes: 0, crowded: true, evidence_has_room: true, erasures_past_limit: 0 };
    for refused in [LogAppend::Client, LogAppend::Erasure { records: 1 }, LogAppend::Deferrable] {
        assert_eq!(crowded.admit([1].into_iter(), refused).err().unwrap().code, crate::errors::LOG_FLUSH_PRESSURE);
    }
    for owed in [LogAppend::Control, LogAppend::Settlement, LogAppend::Flush] {
        assert_eq!(crowded.admit([1].into_iter(), owed).unwrap().retained_bytes, 1);
    }
}

#[test]
fn full_evidence_refuses_new_client_work_and_nothing_owed() {
    let full = LogBudget { byte_limit: Some(1 << 20), retained_bytes: 0, crowded: false, evidence_has_room: false, erasures_past_limit: 0 };
    for refused in [LogAppend::Client, LogAppend::Deferrable] {
        assert_eq!(full.admit([1].into_iter(), refused).err().unwrap().code, crate::errors::EVIDENCE_FULL);
    }
    for owed in [LogAppend::Control, LogAppend::Settlement, LogAppend::Flush] {
        assert_eq!(full.admit([1].into_iter(), owed).unwrap().retained_bytes, 1);
    }
    let reserve = cut_evidence::ERASURE_RESERVE_RECORDS;
    let erased = full.admit([1].into_iter(), LogAppend::Erasure { records: 1 }).unwrap();
    assert_eq!(erased.erasures_past_limit, 1);
    assert_eq!(erased.admit([1].into_iter(), LogAppend::Control).unwrap().erasures_past_limit, 1, "owed work leaves the count");
    let last = LogBudget { erasures_past_limit: reserve - 1, ..full };
    let spent = last.admit([1].into_iter(), LogAppend::Erasure { records: 1 }).unwrap();
    assert_eq!(spent.erasures_past_limit, reserve);
    assert_eq!(spent.admit([1].into_iter(), LogAppend::Erasure { records: 1 }).err().unwrap().code, crate::errors::EVIDENCE_FULL);
    let room = LogBudget { evidence_has_room: true, ..spent };
    assert_eq!(room.admit([1].into_iter(), LogAppend::Client).unwrap().erasures_past_limit, 0, "room restores the reserve");
    let limit = cut_evidence::KEPT_EVIDENCE_QUOTAS << 20;
    assert!(cut_evidence::evidence_has_room(limit - 1, Some(1 << 20)));
    assert!(!cut_evidence::evidence_has_room(limit, Some(1 << 20)));
    assert!(cut_evidence::evidence_has_room(u64::MAX, None));
}

struct Speculation {
    writer_epoch: AppendAuthority,
    pipeline: SpeculativeHead,
    keeper_time: rtdb_log::KeeperTime,
    /// The time that a census of the parked database promised, as the open read it. No batch of this writer is timed below.
    census_fence: Timestamp,
    /// Paces owner-read Beacons after seating, committing a batch or appending a Beacon.
    idle_since: logkeeper_contract::effects::Tick,
    /// When the keepers last answered an append of this writer, or when it was seated.
    answered: logkeeper_contract::effects::Tick,
    hold_gate: Option<Arc<rtdb_lineage::lineage::hold_fence::HoldGate>>,
    /// Every record the writer appends reserves its `Lsn` here.
    next: Lsn,
    /// Grants one version and time per transaction.
    sequencer: Sequencer,
    acknowledged: Lsn,
    outgrown_text: outgrown_text::OutgrownText,
}

impl Grant {
    fn frame(self) -> rtdb_tx::transact::Frame {
        rtdb_tx::transact::Frame::at(self.version).granted(self.time)
    }
}

impl sequencer::Fault {
    fn anomaly(self) -> Anomaly {
        let message = match self {
            Self::Order => "A witnessed decision must follow earlier reservations",
            Self::Exhausted => "The batch exceeds the log, transaction id or system time range",
        };
        Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, message)
    }
}

impl Speculation {
    /// The least census moment that this writer grants to its next batch.
    fn census_floor(&self) -> Timestamp { self.pipeline.meta().census_floor().max(self.census_fence) }

    /// Reserves the next log position for a record that is not a decision (`Pin`, `Beacon`, …).
    fn reserve(&mut self) -> Result<Lsn> {
        let at = self.next;
        self.next = next(at)?;
        Ok(at)
    }

    /// Grants a transaction its version and time from the Home writer's next log position
    /// and speculative predecessor. Nothing is taken until the decision stages an append.
    fn grant_witnessed(
        &self, stream: FrameCoordinates, witnessed: &rtdb_log::Witnessed, census_moment: Timestamp,
        window: rtdb_tx::time_window::TimeWindow,
    ) -> Result<Grant> {
        self.grant_at_floor(stream, census_moment.max(witnessed.upper()).max(witnessed.lower()), window)
    }

    fn grant_at_floor(
        &self, stream: FrameCoordinates, floor: Timestamp, window: rtdb_tx::time_window::TimeWindow,
    ) -> Result<Grant> {
        let first = stream.version(self.next)?;
        self.sequencer.grant(first, self.pipeline.grant_predecessor_time(), floor, window)
            .map_err(sequencer::Fault::anomaly)
    }

    fn grant_batch_at_floor(
        &self, stream: FrameCoordinates, floor: Timestamp, count: usize,
    ) -> Result<sequencer::Batch> {
        let first = stream.version(self.next)?;
        self.sequencer.batch(self.next.0, first, self.pipeline.grant_predecessor_time(), floor, count)
            .map_err(sequencer::Fault::anomaly)
    }

    /// Checks the append position and computes the following position before changing the sequencer.
    fn after_grant(&self, stream: FrameCoordinates, grant: Grant, position: Version) -> Result<Lsn> {
        if position != grant.version {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A decision appends at the version it was granted"));
        }
        stream.check_aligned(self.next, position)?;
        next(self.next)
    }

    fn take_grant(&mut self, grant: Grant, next: Lsn) {
        self.sequencer.took(grant.version);
        self.next = next;
    }
}

/// One serialized database: a writer when it was given a writer epoch, else a scratch reader.
pub struct WriterCore {
    options: WriterOptions,
    db_log: SegmentLog,
    base_protection: Arc<crate::record_protection::LogRecordProtection>,
    /// `options.units`, as an object store.
    store: Arc<UnitStore>,
    /// The pool prefetch, queries and serving read the database's files through, over `store`.
    buffers: Arc<rtdb_unit_store::cache::BufferPool>,
    seat: seat::WriterState,
    /// The database's token keys (pass M's token-key owner), created once, under which `tokens` signs and verifies.
    token_keys: Arc<StoredTokenKeys>,
    tokens: Arc<dyn TokenKeyRing>,
    write_state: writer::WriteState,
    recovery_watch: writer::RecoveryWatch,
    space_watch: writer::SpaceWatch,
    catalogs: Catalogs,
    flush_cut: FlushCut,
    residual_sweep: Option<flush::ResidualSweep>,
    /// Where the newest root was published, once the head could not name its checkpoint. A new root is due.
    unnamed_root: Option<Lsn>,
    /// The published root whose object a collection found damaged. While it is the newest one, a new root is due.
    damaged_root: Option<rtdb_reclaim_ledger::collection::RegisteredRoot>,
    row_expiry: expiry::OwnerExpiry,
    unfinished_erase: erasure::FinishPause,
    /// Paces the attempts of the writer to record an erase of an ancestor.
    unrecorded_erase: erasure::FinishPause,
    /// Where the sweep of the deadline index stands.
    deadline_pages: Arc<rtdb_row_deadlines::PageSweep>,
    bound_reclaim: bound_reclaim::BoundReclaim,
    bound_seed: bound_seed::BoundSeeding,
    recent_frames: recent_frames::RecentFrames,
    kept_evidence: kept_evidence::KeptEvidence,
    /// Fails the next acknowledged entry's apply.
    #[cfg(test)]
    apply_fault: Option<Anomaly>,
    exact_mirror: Arc<std::sync::RwLock<Option<VerifiedExactState>>>,
    answer_floor: rtdb_tx::transact::AnswerFloor,
    /// The erase ledgers of this database's lineage chain as last read, which every head it hands out reads under.
    erasure_reader: Arc<rtdb_erase_ledger::erase_ledger::ErasureReader>,
    applied: tokio::sync::watch::Sender<Lsn>,
    /// The highest restorable floor position this writer raised its head to, which a change feed waits on (wave 46
    /// R6): every floor raise of an awake database is this writer's.
    restorable_floor: tokio::sync::watch::Sender<u64>,
    on_progress: Arc<std::sync::Mutex<Option<Arc<dyn Fn() + Send + Sync>>>>,
    /// Reads pinned on this database's retention.
    read_pins: Arc<read_pins::ReadPins>,
}

/// A census snapshot the writer stored before the log record that names it.
pub(in crate::pipeline) struct StoredCensus {
    pub(in crate::pipeline) digest: rtdb_value::hash::Digest,
    keys: Vec<rtdb_blob::key::ObjectKey>,
    ring: rtdb_keys::names::KeyringId,
    at: Lsn,
}

/// The stored census of a capped fork's genesis.
pub(in crate::pipeline) struct StoredBirthCensus {
    /// The section of the genesis that names it.
    pub(in crate::pipeline) section: rtdb_history::Section,
    stored: StoredCensus,
    /// The rows that the parent erased after the cut and whose image is gone.
    gone: u64,
}

impl WriterCore {
    pub fn options(&self) -> &WriterOptions { &self.options }

    pub fn segment_log(&self) -> &SegmentLog { &self.db_log }

    pub fn unit_store(&self) -> &Arc<UnitStore> { &self.store }

    pub fn catalogs(&self) -> &Catalogs { &self.catalogs }

    pub fn erasure_reader(&self) -> &Arc<rtdb_erase_ledger::erase_ledger::ErasureReader> {
        &self.erasure_reader
    }


    /// A database over `db_log`, built from `options`' separate ports. It only reads until [`crate::SeatLifecycle::open_writer`] seats it.
    pub(crate) fn open(
        options: WriterOptions,
        db_log: SegmentLog,
        protection: crate::record_protection::LogRecordProtection,
    ) -> Result<Self> {
        let store = options.units.store();
        let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::with_budget(Arc::clone(&store), Arc::clone(&options.buffer_budget)));
        let token_keys = Arc::new(StoredTokenKeys::new(
            Arc::clone(&store), options.database.simple().to_string(), options.token_key_service.domain(), 1,
        ));
        let tokens: Arc<dyn TokenKeyRing> = Arc::new(StoredTokenKeyRing::new(
            Arc::clone(options.token_key_service.service()), options.token_key_service.domain(), token_keys.clone(),
        ));
        let erasure_reader = Arc::new(rtdb_erase_ledger::erase_ledger::ErasureReader::new(
            Arc::clone(&store),
            options.domain.clone(),
            options.database,
            options.masking_marks.clone(),
        ).charged_to(Arc::clone(&options.ledger_memory)));
        let catalogs = Catalogs {
            head_extension: options.head_extension,
            monotonic: Arc::clone(&options.monotonic),
            store: Arc::clone(&store), cache: Arc::clone(&options.page_cache), memory: Arc::clone(&options.memory),
            head_memory: Arc::clone(&options.ledger_memory),
            erase_reader: Arc::clone(&erasure_reader),
            fold_meta_limits: options.fold_meta_limits, lineage_keys: options.lineage_keys.clone(),
            successors: options.successors.followed_successors(Arc::clone(&store), options.units.units().clone(), options.database),
        };
        let flush_cut = FlushCut::new(&options.limits, options.flush_max_age, Arc::clone(&options.memory));
        let unpublished = UnpublishedBudget::behind(options.limits, options.reclaim.erasure_behind(options.database))?;
        let write_state = writer::WriteState::new(unpublished, &options.memory);
        let seat = seat::WriterState::unseated();
        let base_protection = Arc::new(protection);
        Ok(Self {
            db_log: db_log.with_record_protection(base_protection.clone()),
            base_protection,
            options,
            store,
            buffers,
            seat,
            token_keys,
            tokens,
            write_state,
            recovery_watch: writer::RecoveryWatch::default(),
            space_watch: writer::SpaceWatch::default(),
            catalogs,
            flush_cut,
            residual_sweep: None,
            unnamed_root: None,
            damaged_root: None,
            row_expiry: expiry::OwnerExpiry::default(),
            unfinished_erase: erasure::FinishPause::default(),
            unrecorded_erase: erasure::FinishPause::default(),
            deadline_pages: Arc::default(),
            bound_reclaim: bound_reclaim::BoundReclaim::default(),
            bound_seed: bound_seed::BoundSeeding::default(),
            recent_frames: recent_frames::RecentFrames::default(),
            kept_evidence: kept_evidence::KeptEvidence::default(),
            #[cfg(test)]
            apply_fault: None,
            exact_mirror: Arc::new(std::sync::RwLock::new(None)),
            answer_floor: Default::default(),
            erasure_reader,
            applied: tokio::sync::watch::channel(Lsn(0)).0,
            restorable_floor: tokio::sync::watch::channel(0).0,
            on_progress: Arc::new(std::sync::Mutex::new(None)),
            read_pins: Arc::default(),
        })
    }

    /// Creates the database's token keys; idempotent. Its units' keys
    /// need no creating here: a publication creates its keyring, and the fork family's lineage key, at its first upload.
    pub(crate) async fn create_keys(&self) -> Result<()> {
        self.token_keys.install(&self.options.token_key_service, 1).await.map(|_| ())
    }

    pub fn retained_log_bytes(&self) -> Option<u64> {
        self.seat.phase.prefix().map(Committed::retained_bytes)
    }

    pub fn token_keys(&self) -> Arc<dyn TokenKeyRing> { Arc::clone(&self.tokens) }

    /// Has compaction keep the versions superseded within the last `window` of system time in this database's
    /// current files, from the record this appends on; refuses a window past [`rtdb_history::history_pin::MAX_HISTORY_WINDOW`].
    /// The window already in force appends nothing. That answer has no append to refuse it, so it reads the log first: a
    /// deposed writer would otherwise report a window that its successor has replaced.
    pub async fn set_history_window(&mut self, window: Duration) -> Result<()> {
        self.require_admitted(rtdb_tx::request::RequestKind::Write)?;
        self.refresh().await?;
        let writer_epoch = self.authority()?;
        if self.history_window()? == window { return Ok(()); }
        let micros = pipeline_step::saturating_duration_micros(window.as_micros());
        let section = rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryWindow { micros })?;
        let meta = &self.require_prefix()?.transactions.head().meta;
        meta.fold_control(&section, meta.head().basis.position())?;
        self.writes().append_sections(writer_epoch, rtdb_history::Entry::new(vec![section])?).await?;
        // The window is recorded, so an error behind it does not undo it.
        self.flush_read().advance_history_floor(writer_epoch).await.map(drop).map_err(Anomaly::with_prior_use_unknown)
    }

    /// Writes `census`, the state the record at `at` leaves, for that record to name. Hands claim custody from the
    /// temporary leased writer-epoch upload tag over to `LogTail { position: at, projected: 0 }` carrying the
    /// publication keyring so once a root covers `at` collection reclaims superseded snapshots without waiting for
    /// the writer epoch to end. Fails closed if the upload lease no longer retains `UPLOAD_COMMIT_MARGIN`, leaving
    /// no log-tail claim and keeping the leased writer-epoch tag for orphan collection.
    pub(in crate::pipeline) async fn persist_census_snapshot(
        &self, writer_epoch: AppendAuthority, at: Lsn, census: &rtdb_fold_persisted::census::CensusFold,
    ) -> Result<StoredCensus> {
        let upload_expires = self.flush_read().upload_lease_expires().await?;
        self.persist_census_snapshot_leased(writer_epoch, at, census, upload_expires).await
    }

    async fn persist_census_snapshot_leased(
        &self, writer_epoch: AppendAuthority, at: Lsn, census: &rtdb_fold_persisted::census::CensusFold,
        upload_expires: u64,
    ) -> Result<StoredCensus> {
        let tag = self.flush_read()
            .publications_at_head(writer_epoch, upload_expires)?
            .tracked_tag();
        let (keys_ring, store) = self.options.units.publication(tag.clone());
        let (digest, keys) = rtdb_fold_persisted::catalog::write_census_snapshot(
            self.options.database, census, self.catalogs.lineage_keys.object_names(), &store,
        ).await?;
        keys_ring.publish().await?;
        let ring = keys_ring.ring()?;
        if !self.flush_read().has_upload_lease_margin(upload_expires).await? {
            return Err(Anomaly::from_code(
                crate::errors::ROOT_OVERTAKEN,
                "The census upload lease is too close to expiry to commit; retry with a fresh upload",
            ));
        }
        let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(self.store.as_ref());
        records
            .claim_log_tail_with_ring(self.options.database, at, Some(ring), &keys)
            .await?;
        if !self.flush_read().has_upload_lease_margin(upload_expires).await? {
            let _ = records.withdraw_log_tail(self.options.database, at, Some(ring), &keys).await;
            return Err(Anomaly::from_code(
                crate::errors::ROOT_OVERTAKEN,
                "The census upload lease lost its margin while claiming the log tail; retry with a fresh upload",
            ));
        }
        tag.release_objects(&keys.iter().cloned().collect()).await?;
        Ok(StoredCensus { digest, keys, ring, at })
    }

    /// Promotes `census`'s log-tail claim to record its committed projection `version` once the record naming it
    /// committed there, then removes the unprojected placeholder claim so post-erase `review_images` sees the exact
    /// projection version while superseded snapshots remain collectable in the live writer epoch.
    pub(in crate::pipeline) async fn claim_committed_census(
        &self, version: rtdb_value::coord::Version, census: &StoredCensus,
    ) -> Result<()> {
        rtdb_reclaim_ledger::collection::CollectionRecords::new(self.store.as_ref())
            .commit_log_tail(self.options.database, census.at, version, Some(census.ring), &census.keys).await
    }

    /// The persisted census a capped fork's genesis at `at` must name, `None` where the birth inherits its parent's.
    /// Every later record folds over it, so the child counts its own rows from its first one.
    pub(in crate::pipeline) async fn persist_birth_census(
        &mut self, epoch: AppendAuthority, at: Lsn,
    ) -> Result<Option<StoredBirthCensus>> {
        if self.require_prefix()?.transactions.head().meta.census_fold().deferred_boundary().is_none() { return Ok(None); }
        self.erasure_work().refresh_ledgers_now().await?;
        let Some(birth) = self.counted_head()?.birth_census(&self.buffers, &self.options.memory).await? else { return Ok(None) };
        let stored = self.persist_census_snapshot(epoch, at, &birth.census).await?;
        let section = rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::CensusSnapshot::base(stored.digest))?;
        Ok(Some(StoredBirthCensus { section, stored, gone: birth.gone }))
    }

    /// Promotes the claim of a birth census whose genesis committed at `at`, and reports the counts that it lost.
    pub(in crate::pipeline) async fn claim_birth_census(&self, at: Lsn, birth: &StoredBirthCensus) -> Result<()> {
        self.report_lost_counts(birth.gone, 0);
        let version = self.require_prefix()?.stream.version(at)?;
        if let Err(error) = self.claim_committed_census(version, &birth.stored).await {
            tracing::warn!(database = %self.options.database, code = %error.code.name, "Could not claim a birth census at its version");
        }
        Ok(())
    }

    pub async fn edit_census_register(&mut self, declaration: rtdb_format::census::CensusRegister) -> Result<()> {
        self.require_admitted(rtdb_tx::request::RequestKind::Write)?;
        self.refresh().await?;
        let epoch = self.authority()?;
        let head = self.counted_head()?;
        if head.meta.census_register() == &declaration { return Ok(()); }
        let previous = head.meta.census_register().version();
        let time = self.census_moment().await?;
        let census = head.rebuild_census_register(previous, declaration.clone(), time, &self.buffers, &self.options.memory).await?;
        let at_lsn = self.seat.phase.writer().ok_or_else(rtdb_log::no_writer)?.next;
        let version = self.require_prefix()?.stream.version(at_lsn)?;
        let stored_census = self.persist_census_snapshot(epoch, at_lsn, &census).await?;
        let edit = rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::CensusRegisterEdit {
            previous, declaration,
        })?;
        let snapshot = rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::CensusSnapshot::base(stored_census.digest))?;
        self.writes().append_sections(epoch, rtdb_history::Entry::new(vec![edit, snapshot])?).await?;
        if let Err(error) = self.claim_committed_census(version, &stored_census).await {
            tracing::warn!(database = %self.options.database, code = %error.code.name,
                "Could not claim a census register edit at its version");
        }
        // The edit is recorded, so an error behind it does not undo it.
        self.flush_writer().flush().await.map_err(Anomaly::with_prior_use_unknown)?;
        self.flush_writer().publish_catalog(epoch).await.map_err(Anomaly::with_prior_use_unknown)?;
        Ok(())
    }

    /// The earliest system time from which an old-cut read is readable: the head image's folded history floor,
    /// [`rtdb_fold_persisted::catalog::FoldImage::read_floor`], the same on the writer and on every follower that has applied
    /// as far.
    pub fn history_floor(&self) -> Result<Timestamp> {
        Ok(self.require_prefix()?.transactions.head().catalog().fold().read_floor())
    }

    /// How far back in system time this database keeps superseded versions in its current files, as of its head;
    /// zero keeps only what is current.
    pub fn history_window(&self) -> Result<Duration> {
        Ok(self.require_prefix()?.transactions.head().meta.history_window())
    }

    pub fn monotonic(&self) -> Arc<dyn logkeeper_contract::effects::Monotonic> { Arc::clone(&self.options.monotonic) }

    pub fn wall(&self) -> Arc<dyn logkeeper_contract::effects::WallClock> { Arc::clone(&self.options.wall) }

    pub fn database_id(&self) -> [u8; 16] {
        *self.options.database.as_bytes()
    }

    /// The pool serving reads the database's files through, confined to its fork family.
    pub fn buffers(&self) -> Arc<rtdb_unit_store::cache::BufferPool> {
        Arc::clone(&self.buffers)
    }

    pub fn role(&self) -> Role {
        self.seat.phase.serving()
            .map_or(Role::Follower, |writer| Role::Writer(writer.writer_epoch.epoch))
    }

    /// The applied head: the live index over the current catalog, and the fold metadata.
    /// A cheap clone, read without refreshing; call `watch_applied` for freshness.
    /// Refuses as [`Self::require_prefix`] does while no prefix is recovered: such a database may hold rows, pins and a
    /// placed family, so it is never answered as an empty one.
    pub fn applied_head(&self) -> Result<HeadState> {
        self.read_head(self.durable_transactions()?.head())
    }

    /// The metadata of the applied head under the keeper witness that the next record carries. A replay folds that witness
    /// before the sections of the record, so a control record that depends on time is judged over this head.
    fn head_under_next_witness(&self) -> Result<rtdb_fold_persisted::history::DbHead> {
        let meta = self.applied_head()?.meta.as_ref().clone();
        // The folded and the pending bound are both widened once already. The policy floor counts in, since a stricter clock
        // policy can be installed before the record is sealed.
        let pending = self.db_log.seat().and_then(|seat| seat.witnessed.pending_lower_under(seat.log.policy_floor()));
        Ok(match pending { Some(lo) => meta.witnessed(Timestamp(lo.as_micros())), None => meta })
    }

    /// The applied head with every stored row that a count has to hold. Held copies that no closing record keeps are among them,
    /// because the record that removes them takes them out of the count.
    fn counted_head(&self) -> Result<HeadState> { self.erasure().masked(self.durable_transactions()?.head()) }

    /// `head` under the erasures as last read, for a reader: held copies that no closing record keeps yet are hidden.
    fn read_head(&self, head: &HeadState) -> Result<HeadState> {
        let masked = self.erasure().masked(head)?;
        let masks = Arc::clone(masked.snapshot().lineage_erasures());
        Ok(masked.for_readers(masks))
    }

    /// Reads the chain's erase ledgers where no reading stands yet, as after a root was installed without a seat.
    pub(crate) async fn read_erases_once(&mut self) -> Result<()> {
        if self.erasure_reader.reading().is_some() { return Ok(()); }
        self.erasure_work().refresh_ledgers_now().await
    }

    /// The applied head of a database the test has opened.
    #[cfg(test)]
    #[track_caller]
    pub(crate) fn head(&self) -> HeadState { self.applied_head().expect("the test opened this database") }

    async fn publish_scoped_birth_if_missing(&self, at: Lsn) -> Result<()> {
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let Some(registers) = &seat.log.scoped_heads else { return Ok(()); };
        if registers.birth(&seat.log.db).await.map_err(rtdb_log::log_anomaly)?.is_some() { return Ok(()); }
        let (segment, segment_end) = seat.log.segment_holding(at).await.map_err(rtdb_log::log_anomaly)?
            .into_segment_or_loss()?
            .ok_or_else(rtdb_log::seal_pack::malformed)?;
        let frame = seat.log.acknowledged_frame(&segment, at, segment_end).await?
            .into_option_or_loss()?
            .ok_or_else(|| rtdb_log::log_anomaly(Refusal::Unreachable))?;
        let birth = rtdb_log::sealed_frame::SealedBirth::from_frame(frame)?;
        registers.publish_birth(&birth).await.map_err(rtdb_log::log_anomaly)
    }

    async fn settle_seated_start(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        if let Some(seat) = self.db_log.seat() {
            writer::row_deadlines::settle(&seat.log).await?;
            self.upgrade_reaction_debt(&seat.log, writer_epoch).await?;
            // An append arms the conversions it decides before its record; those a restore brings back follow its record.
            if self.require_prefix()?.transactions.head().meta.last_restore_marker().is_some() {
                self.arm_recovered_reaction_conversions(&seat.log).await?;
            }
        }
        Ok(())
    }

    async fn admit_and_reclaim_start(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        if rtdb_reclaim_ledger::collection::CollectionRecords::new(self.store.as_ref()).any_writer_claim_before(self.options.database, writer_epoch.epoch.0).await? {
            self.flush_read().collect_or_warn().await;
        }
        self.writes().admit_schemas(writer_epoch).await?;
        self.writes().admit_revocation_schemas(writer_epoch).await?;
        self.retire_staged_payload_keys().await
    }

    /// Settles what a previous writer left pending, installs this database's writer at the head and appends `first` as
    /// its first record, then raises the format floor and finishes a pending erasure.
    /// Registering under the new writer epoch ends every earlier one, so it collects what an earlier writer epoch uploaded and left
    /// unpublished (IDEAL §5), when one has left a tag.
    async fn start_writer(
        &mut self, writer_epoch: AppendAuthority, serving: writer::Serving, census_fence: Timestamp,
        first: Option<seat::FirstRecord>, birth_at: Option<Lsn>,
    ) -> Result<()> {
        self.writes().install_writer(writer_epoch, serving, census_fence)?;
        let started = async {
            // Nothing precedes the first record on the segment.
            let cut_boundary = match first {
                Some(seat::FirstRecord::Genesis(genesis)) => {
                    self.writes().append_genesis(writer_epoch, genesis).await?;
                    false
                }
                Some(seat::FirstRecord::Boundary { end }) => {
                    self.flush_writer().cut_boundary(writer_epoch, end).await?;
                    true
                }
                None => false,
            };
            if let Some(at) = birth_at {
                self.publish_scoped_birth_if_missing(at).await?;
            }
            self.settle_seated_start(writer_epoch).await?;
            // No root of this writer may cover, and so let go, a restore the head does not name yet.
            self.settle_last_restore(writer_epoch).await?;
            self.flush_read().register_roots(writer_epoch, None).await?;
            self.admit_and_reclaim_start(writer_epoch).await?;
            // H.19 G4: a stopped writer's hold is first made the publication its committed erase owes, or removed; only then
            // does the owed entry publish, through that one instance.
            self.settle_previous_family_hold(writer_epoch).await?;
            self.erasure_work().finish_owed_erasure().await?;
            if cut_boundary {
                self.flush_writer().complete_empty_boundary(writer_epoch).await;
            }
            Ok(())
        }.await;
        if started.is_err() {
            self.writes().withdraw_writer();
        }
        started
    }

    /// A mirror of the committed head for reads that need not confirm the writer's epoch.
    pub fn exact_mirror(&self) -> ExactQuorumMirror {
        ExactQuorumMirror::new(self.seat.fresh.clone(), Arc::clone(&self.exact_mirror))
    }

    pub(crate) fn clear_exact_mirror(&self) {
        *self.exact_mirror.write().unwrap_or_else(|e| e.into_inner()) = None;
    }

    /// No mirror stands while the ledgers read here lack an erase that the head folded: the cut would show the erased rows.
    fn publish_exact_mirror(&self) {
        let ready = self.seat.phase.ready();
        let next = if pipeline_step::exact_mirror_eligible(ready.is_some(), self.unread_erase().is_some()) {
            ready.and_then(|state| {
                let applied = state.capture_basis(self.durable_transactions().ok()?.head().clone()).ok()?;
                VerifiedExactState::capture(
                    self.database_id(), state.head, applied, &self.erasure_reader,
                    || self.erase_ledger(),
                )
            })
        } else {
            None
        };
        let previous = std::mem::replace(&mut *self.exact_mirror.write().unwrap_or_else(|e| e.into_inner()), next);
        drop(previous);
    }

    pub async fn assign_follower(&mut self, owner: &Arc<()>) -> Result<()> {
        if !pipeline_step::follower_assign_admitted(self.seat.phase.writer().is_some(), self.seat.assigned_follower.strong_count()) {
            return Err(follower_unavailable());
        }
        self.refresh().await?;
        self.seat.assigned_follower = Arc::downgrade(owner);
        Ok(())
    }

    /// Assigns `owner` on this read-only seat and returns the initial [`FollowerSeed`] for
    /// `rtdb_database::replica::Replica` to own follower reads and progress catch-up (Pass E §3.4).
    pub async fn open_replica_follower(&mut self, owner: &Arc<()>) -> Result<FollowerSeed> {
        self.assign_follower(owner).await?;
        let state = self.follower_state(owner)?;
        let target_head = state.head;
        let recorded_cut = state.recorded_cut();
        let mut catalogs = self.catalogs.clone();
        catalogs.store = Arc::new(catalogs.store.with_read_context(&rtdb_unit_store::ReadContext::new(rtdb_unit_store::IoClass::Replay)));
        let observed = self.db_log.observe();
        let mut follower = match &self.seat.opening_root {
            Some(opening) => rtdb_tx::follower::Follower::from_cold(
                &opening.root,
                self.db_log.clone(),
                catalogs,
                self.options.adapter_receipt_retention,
            )
            .await?,
            None => rtdb_tx::follower::Follower::new(
                self.db_log.clone(),
                catalogs,
                self.options.adapter_receipt_retention,
            ),
        };
        if pipeline_step::follower_needs_catch_up(self.db_log.seat().is_some(), target_head.0, follower.position().0) {
            follower.catch_up_to(target_head).await?;
        }
        follower.set_recorded_cut(recorded_cut);
        Ok(FollowerSeed {
            follower,
            observed,
            services: Arc::new(FollowedServices {
                archive: crate::cut_evidence::ArchiveSource {
                    store: self.store.clone(), domain: self.options.domain.clone(), units: self.options.units.clone(),
                },
                protection: self.base_protection.clone(),
                monotonic: self.monotonic(),
                buffers: self.buffers(),
                memory: self.options.memory.clone(),
                unpublished_bytes: self.options.limits.unpublished_bytes,
                erasure_reader: self.erasure_reader.clone(),
                domain_objects: Arc::clone(&self.options.domain_objects),
            }),
        })
    }





    #[cfg(test)]
    pub async fn recorded_census(
        &self, time: Option<Timestamp>,
    ) -> Result<rtdb_fold_persisted::census::Aggregate> {
        self.recorded_census_at(time).await.map(|(aggregate, _)| aggregate)
    }

    pub async fn recorded_census_at(
        &self, time: Option<Timestamp>,
    ) -> Result<(rtdb_fold_persisted::census::Aggregate, Timestamp)> {
        use rtdb_fold_persisted::census::Aggregate;

        let state = self.require_prefix()?;
        let home = state.transactions.head();
        let time = time.unwrap_or_else(|| home.meta.census_fold().time());
        let moment_time = home.meta.census_fold().moment_time();
        let mut aggregate = Aggregate::empty(home.meta.census_register().clone());
        let read = self.erasure_reader.require_reading()?;

        let mut fold = match self.erasure().masked(home)?.birth_census(&self.buffers, &self.options.memory).await? {
            Some(birth) => birth.census,
            None => home.meta.census_fold().clone(),
        };
        fold.advance_at(time, moment_time)?;
        let catalog = home.snapshot().table_catalog();
        let placed_masks = home.meta.source_erasures(read.erasures());
        let totals = fold.aggregate_with_erases(home.snapshot().lineage_keys(), catalog.entries().map(|entry| &entry.table), &placed_masks)?;
        aggregate.merge(&totals)?;
        Ok((aggregate, moment_time))
    }



    /// The lowest system time held by a reader, which bounds the history floor and compaction horizon.
    pub fn pinned_floor_time(&self) -> Option<Timestamp> {
        self.read_pins.floor_time()
    }

    /// Pins this database's retention at `at` and returns the state it reads there: a database of one shard's
    /// [`ShardReads::pin_cut`] (SHARD-v2 ix-interface 2). Refused Busy `rtdb.shard/incomplete` while the writer has not
    /// applied `at`. The pin holds the system time of the head when it is the head `at` names, and every time otherwise.
    pub fn pin_read(&self, at: Version) -> Result<(read_pins::ReadPin, HeadState)> {
        let head = self.applied_head()?;
        let cut = head.meta.head();
        if pipeline_step::pin_read_incomplete(cut.basis.position(), at.0) {
            return Err(Anomaly::from_code(crate::errors::INCOMPLETE, "The writer has not applied the version a pin names")
                .with_context("version", at.0.into()));
        }
        let time = if cut.basis.position() == at.0 { cut.system_time } else { Timestamp::MIN };
        Ok((self.read_pins.pin(at, time), head))
    }


    pub fn follower_state(&self, owner: &Arc<()>) -> Result<&Committed> {
        self.require_locally_clear()?;
        if !pipeline_step::follower_state_admitted(
            self.seat.assigned_follower.ptr_eq(&Arc::downgrade(owner)),
            self.seat.phase.writer().is_some(),
        ) {
            return Err(follower_unavailable());
        }
        self.seat.phase.prefix().ok_or_else(follower_unavailable)
    }

    /// Watches the log position this database has applied, and the log past it.
    pub fn watch_applied(&self) -> AppliedWatch {
        self.db_log.watch_applied(self.applied.subscribe())
    }

    /// Watches the restorable floor position this writer raised its head to: it changes on every raise, never on a
    /// head that kept its floor.
    pub fn watch_restorable_floor(&self) -> tokio::sync::watch::Receiver<u64> {
        self.restorable_floor.subscribe()
    }

    /// Records the floor `head` carries after this writer raised it.
    pub(crate) fn raised_restorable_floor(&self, head: &logkeeper_contract::Versioned<logkeeper_contract::Head>) {
        self.kept_evidence.floor_raised(head);
        if let Ok(floor) = rtdb_log::restorable_floor::RestorableFloor::from_head(head) {
            self.restorable_floor.send_if_modified(|seen| {
                let raised = pipeline_step::restorable_floor_advances(floor.position, *seen);
                if raised { *seen = floor.position; }
                raised
            });
        }
    }

    /// Lets the placement schedule its writer visit on apply or flush pressure without a watch task.
    pub fn on_local_progress(&mut self, notify: impl Fn() + Send + Sync + 'static) {
        *self.on_progress.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Arc::new(notify));
    }

    /// Asks the placement to visit this writer. The lock is free while the callback runs.
    fn notify_progress(&self) {
        let notify = self.on_progress.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone();
        if let Some(notify) = notify { notify(); }
    }

    /// Installs `state`, whose head `observed` produced. What a quorum acknowledged before the segment's end is recorded
    /// is served from an unended tail: its claim, on the segment `observed` names, is in a served log before any reader can
    /// see the position, or the position is not installed. A read-only seat of a process that writes nothing asks a pool
    /// node for it here on each refresh; what it reads at one refresh is one read's, so only a replica watches the lapse.
    async fn install_committed(&mut self, state: Committed, observed: rtdb_log::segment_log::Observed) -> Result<()> {
        let state = state.with_frame_facts(self.db_log.facts());
        let head = state.head;
        observed.serve(head).await?;
        self.write_state.unpublished.set_live(state.transactions.head().live().live_batch_bytes());
        self.seat.phase.install(state);
        self.publish_exact_mirror();
        let advanced = self.applied.send_if_modified(|applied| std::mem::replace(applied, head) != head);
        if advanced {
            self.notify_progress();
        }
        Ok(())
    }

    pub fn retained_floor(&self) -> Option<Lsn> {
        self.seat.phase.prefix().map(|state| state.floor)
    }

    /// The applied prefix of a database the test has opened.
    #[cfg(test)]
    #[track_caller]
    pub(crate) fn state(&self) -> &Committed { self.require_prefix().expect("the test opened this database") }

    /// Returns the applied prefix, or `no_writer` / the sticky regression fault when none is loaded. A failed or
    /// cancelled apply and a failed replay leave none until the next replay, so every request can meet its absence.
    pub(crate) fn require_prefix(&self) -> Result<&Committed> {
        match pipeline_step::prefix_status(self.seat.phase.prefix().is_some(), self.seat.phase.regressed().is_some()) {
            pipeline_step::PrefixStatus::Ready => self.seat.phase.prefix().ok_or_else(rtdb_log::no_writer),
            pipeline_step::PrefixStatus::Regressed => Err(self.seat.phase.regressed().cloned().unwrap_or_else(rtdb_log::no_writer)),
            pipeline_step::PrefixStatus::Missing => Err(rtdb_log::no_writer()),
        }
    }

    pub fn durable_transactions(&self) -> Result<&TransactState> {
        let replay = &self.require_prefix()?.transactions;
        let writer_durable = self.seat.phase.writer().map(|writer| writer.pipeline.durable());
        let same_cut = writer_durable.is_some_and(|durable| durable.head().cut() == replay.head().cut());
        Ok(if pipeline_step::durable_uses_writer(writer_durable.is_some(), same_cut) {
            writer_durable.unwrap_or(replay)
        } else {
            replay
        })
    }

    #[track_caller]
    pub fn authority(&self) -> Result<AppendAuthority> {
        Ok(self.authorized_writer()?.writer_epoch)
    }

    #[track_caller]
    fn authorized_writer(&self) -> Result<&Speculation> {
        self.require_locally_clear()?;
        if let Some(writer) = self.seat.phase.serving() {
            return Ok(writer);
        }
        tracing::debug!(database = %self.options.database, caller = %std::panic::Location::caller(),
            local_epoch = ?self.seat.phase.writer().map(|writer| writer.writer_epoch.epoch),
            log_epoch = ?self.seat.phase.prefix().map(|state| state.epoch),
            recovering = self.seat.phase.recovering(), "Log writer refused authority");
        Err(no_writer())
    }

    /// Recovery may still need a revoked capability to fence its suffix. Publication
    /// and client answers additionally require the local opening to remain live.
    fn require_live_seat(&self) -> Result<()> {
        self.db_log.seat().ok_or_else(no_writer)?.require_current().map_err(segment_log_error)
    }

    fn require_live_append(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        self.require_authority(writer_epoch)?;
        self.require_live_seat()
    }

    /// An admitted operation continues only while the writer it was admitted under is still this database's writer.
    fn require_authority(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        let (has_writer, current_epoch) = match self.seat.phase.writer() {
            Some(writer) => (true, writer.writer_epoch.epoch.0),
            None => (false, 0),
        };
        if !pipeline_step::writer_authority_matches(has_writer, current_epoch, writer_epoch.epoch.0) {
            return Err(no_writer());
        }
        Ok(())
    }

    pub(super) fn keeper_time_source(&self) -> Option<rtdb_log::KeeperTime> {
        let writer = self.seat.phase.writer();
        let seat = self.db_log.seat();
        let has_installed = seat.is_some_and(|s| s.stand().installed_head.is_some());
        match pipeline_step::keeper_time_source_kind(writer.is_some(), seat.is_some(), has_installed, self.seat.fresh.is_some()) {
            pipeline_step::KeeperTimeSourceKind::Writer => writer.map(|w| w.keeper_time.clone()),
            // A read-only seat never held a writer capability. It can ask the cell
            // for time, but cannot consume a prepared writer challenge.
            pipeline_step::KeeperTimeSourceKind::SeatUninstalled => seat.map(|s| rtdb_log::KeeperTime::new(&s.log)),
            pipeline_step::KeeperTimeSourceKind::SeatInstalled => seat.map(rtdb_log::KeeperTime::seated),
            pipeline_step::KeeperTimeSourceKind::Fresh => self.seat.fresh.as_ref().map(|fresh| rtdb_log::KeeperTime::new(fresh.log())),
            pipeline_step::KeeperTimeSourceKind::None => None,
        }
    }

    /// The time that a deadline stored here counts from: this host's wall clock, held to the keepers' time
    /// ([`rtdb_log::KeeperTime::wall_time`]). A database with no log of its own has only its wall.
    async fn stored_now(&self) -> Result<Timestamp> {
        let wall = self.options.wall.now().as_micros();
        match self.keeper_time_source() {
            Some(keepers) => keepers.wall_time(wall).await,
            None => Ok(Timestamp(wall)),
        }
    }

    /// Keeper-witnessed time, asked after this call began: an after-T judgement needs `lower() >= T`, a before-T one
    /// `upper() < T`.
    pub async fn keeper_time(&self) -> Result<rtdb_log::Witnessed> {
        let keepers = self.keeper_time_source().ok_or_else(no_writer)?;
        keepers.witness().await
    }

    /// The database followed by its lineage chain through the ancestors of `descent`, nearest first, declared losses
    /// included, read from the domain's objects.
    pub async fn chain_of(&self, descent: rtdb_lineage::lineage::Descent) -> Result<Vec<Uuid>> {
        rtdb_maintenance::jobs::lineage_chain(self.options.domain_objects.as_ref(), self.options.database, descent).await
    }

    /// Leaves the rows of settled erases in the ledgers of the chain, as far as the next refresh may for `root`
    /// ([`erasure::leave_settled_rows`]).
    async fn leave_settled_rows(&self, root: &rtdb_fold_persisted::durable_roots::ColdRoot) -> Result<()> {
        let chain = self.chain_of(self.require_prefix()?.transactions.head().meta.descent()).await?;
        erasure::leave_settled_rows(&self.erasure_reader, self.store.as_ref(), &chain, root).await;
        Ok(())
    }

    /// Whether a job planned against `planned` applied something else than what counts of the erase ledgers of the
    /// database's lineage chain through `descent`: it may carry versions a newer erase hides into a new object, or have
    /// left out rows for an ancestor's entry that no read applies.
    pub async fn ledger_overtaken(&self, descent: rtdb_lineage::lineage::Descent, planned: &rtdb_fold_core::erasure::LedgerMark) -> Result<bool> {
        let chain = self.chain_of(descent).await?;
        rtdb_erase_ledger::erase_ledger::overtaken(
            self.options.domain_objects.as_ref(), &self.options.domain, self.options.masking_marks.as_ref(), &chain, planned,
        ).await
    }

    /// The next census moment, bounded by the keeper witness, the prior moments and witnesses of the log, and the census read fence.
    pub async fn census_moment(&self) -> Result<Timestamp> {
        let witnessed = self.keeper_time().await?.upper();
        self.census_moment_at(witnessed)
    }

    fn census_moment_at(&self, witnessed: Timestamp) -> Result<Timestamp> {
        let writer = self.seat.phase.writer().ok_or_else(rtdb_log::no_writer)?;
        Ok(witnessed.max(writer.census_floor()))
    }
}

fn follower_unavailable() -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::FOLLOWER_UNAVAILABLE, "An exclusive local Multi follower is required")
}

/// Read-only services for the same database as the replica's prefix.
pub struct FollowedServices {
    pub archive: crate::cut_evidence::ArchiveSource,
    pub protection: Arc<crate::record_protection::LogRecordProtection>,
    pub monotonic: Arc<dyn logkeeper_contract::effects::Monotonic>,
    pub buffers: Arc<rtdb_unit_store::cache::BufferPool>,
    pub memory: Arc<rtdb_budget::memory::MemoryBudget>,
    pub unpublished_bytes: u64,
    pub erasure_reader: Arc<rtdb_erase_ledger::erase_ledger::ErasureReader>,
    /// Where the lineage of the database is read.
    pub domain_objects: Arc<UnitStore>,
}

impl FollowedServices {
    /// Whether the ledgers read here hold the erase that the database's own log records at `erase`.
    pub fn masks_own_erase(&self, erase: rtdb_value::coord::Version) -> bool {
        self.erasure_reader.reading().is_some_and(|read| read.erasures().hold_erase_at(&[], erase.0))
    }

    /// Reads the erase ledgers of the database of `head` and of its ancestors afresh.
    pub async fn refresh_masks(&self, head: &HeadState) -> Result<()> {
        let database = Uuid::from_bytes(head.cut().basis.database_id());
        let chain = rtdb_maintenance::jobs::lineage_chain(self.domain_objects.as_ref(), database, head.meta.descent());
        self.erasure_reader.refresh(chain, rtdb_erase_ledger::erase_ledger::AncestorMarks::Fresh).await.map(drop)
    }

    pub fn masked(&self, head: &HeadState) -> Result<HeadState> {
        erasure::mask_applied_head(head, &self.erasure_reader)
    }
}

/// Passive follower fold and read services handed to the replica.
pub struct FollowerSeed {
    pub follower: rtdb_tx::follower::Follower,
    /// What the seed's fold observed, captured before it read: the replica serves the seed's position under it.
    pub observed: rtdb_log::segment_log::Observed,
    pub services: Arc<FollowedServices>,
}

/// Binds the commitment a decision of the wire request `request` signs. Whoever knows the salt can test guesses of an erased
/// outcome, so it is drawn at random and never derived from the request.
fn bind_decision(
    entropy: &dyn logkeeper_contract::effects::Entropy, request: Option<rtdb_value::hash::Digest>,
) -> Result<Option<rtdb_typed::submit::decision::Binding>> {
    let Some(request) = request else { return Ok(None) };
    let mut salt = [0; 32];
    entropy.fill_bytes(&mut salt).map_err(rtdb_effects::entropy_failed)?;
    Ok(Some(rtdb_typed::submit::decision::Binding { salt, request }))
}

fn missing_receipt() -> Anomaly {
    Anomaly::from_code(
        crate::errors::MISSING_RECEIPT,
        "The committed transaction did not produce a receipt",
    ).with_prior_use_unknown()
}


#[cfg(test)]
mod tests;
