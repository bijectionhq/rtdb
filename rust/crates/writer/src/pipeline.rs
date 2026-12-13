use rtdb_unit_store::unit_store::UnitStore;
use rtdb_log::AppliedWatch;
use rtdb_log::no_writer;
use rtdb_fold_persisted::exact_mirror::{ExactQuorumMirror, VerifiedExactState};
use std::{sync::Arc, time::Duration};

use rtdb_keys::tokens::TokenKeyRing;
use {rtdb_keys::database_keys::DatabaseKeys, rtdb_unit_store::crypt::{token_keys::StoredTokenKeys, tokens::StoredTokenKeyRing}};
use rtdb_format::log_record::ContinuingRecord as Record;
use rtdb_fold_persisted::head::HeadState;
use rtdb_fold_persisted::catalog::{Limits, UnpublishedBudget};
use rtdb_value::coord::TimedCut as Cut;
use logkeeper_contract::Lsn;
use rtdb_tx::transact::{
    Decision, TransactState, TransactionRecord,
};
use crate::{runtime, speculation::SpeculativeHead};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp, coord::Version}, rtdb_budget::memory::MemoryBudget};
use uuid::Uuid;

use {rtdb_value::coord::WriterEpoch, rtdb_log::segment_log::{SegmentLog, segment_log_error, next}};

use rtdb_fold_persisted::catalog::roots::Catalogs;

use rtdb_log::segment_log::Entry;
use rtdb_history::frame_header::FrameCoordinates;
use rtdb_tx::replay::Committed;

mod admission;
pub mod fences;
pub mod flush;
pub mod floor_raise;
mod grant;
pub use grant::{Drained, EquivocationReport, Narrowing, ScopeRef, SeatGrant, WriterAdmission};
mod lineage_masks;
pub mod erasure;
pub mod expiry;
pub use adapter_submit::{CommittedErase, EraseSite};
pub(crate) mod fork;
pub mod adapter_submit;
pub mod cut_evidence;
pub mod backup;
pub mod restore;
pub(crate) mod seat;
pub use seat::Roll;
mod park;
pub use park::ColdParked;
mod fresh;
pub use fresh::ReadIndex;
#[cfg(test)]
pub(crate) mod test_support;
pub mod writer;
pub mod sequencer;
pub mod plane;
pub mod turns;
pub mod read_pins;
use sequencer::{GlobalGate, Grant, GrantRequest, Predecessor, Sequencer};
pub mod suspension;
mod quarantine;
mod replay;
pub use flush::Parked;
use flush::FlushCut;
pub use flush::page_cache;
pub use writer::{PlannedPublisher, WriterHandle, WriterStatus};

/// How long an adapter receipt answers a retry in a deployment that names none
/// (`WriterOptions::adapter_receipt_retention`), as long as the lifecycle's retry keys.
pub const DEFAULT_ADAPTER_RECEIPT_RETENTION: Duration = rtdb_tx::transact::ADAPTER_RECEIPT_RETENTION;

/// The legal erasure bound a deployment that names none runs with (`WriterOptions::legal_erasure_bound`): 30 days.
pub const DEFAULT_LEGAL_ERASURE_BOUND: Duration = rtdb_history::erasure_time::LEGAL_ERASURE_BOUND;

/// The erase backlog a deployment that names none runs with (`WriterOptions::erase_backlog`).
pub const DEFAULT_ERASE_BACKLOG: usize = 64;

/// The erase-ledger bytes a deployment that names none lets one database hold in memory
/// (`WriterOptions::erase_ledger_bytes`).
pub const DEFAULT_ERASE_LEDGER_BYTES: u64 = 64 << 20;

/// The data and search-run pages one erase job pass reads for its audit in a deployment that names none
/// (`rtdb_erasure::ErasureOptions::erase_audit_pages`).
pub const DEFAULT_ERASE_AUDIT_PAGES: usize = 16_384;

pub struct WriterOptions {
    pub head_extension: Option<&'static dyn rtdb_fold_persisted::HeadExtension>,
    pub monotonic: Arc<dyn rtdb_effects::Monotonic>,
    pub wall: Arc<dyn rtdb_effects::WallClock>,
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
    /// The node budget the database's buffer pool, over `units`, shares with every other database's.
    pub buffer_budget: Arc<rtdb_read_tiers::cache::CacheBudget>,
    /// The domain's key service narrowed to this database, which holds its token keys.
    pub token_key_service: DatabaseKeys,
    /// The most erases of this database that may wait for their erase job before a new one is refused
    /// `Overloaded{erase}`.
    pub erase_backlog: usize,
    /// The most bytes this database holds of its lineage chain's erase ledgers, counted at
    /// [`erase_ledger::SUBJECT_BYTES`](rtdb_fold_persisted::ledger::erase_ledger::SUBJECT_BYTES) per erased iid. A chain whose ledgers
    /// hold more is refused `Overloaded{erase}` at each refresh until compaction of the chain's databases, or fewer
    /// erases, bring it back under.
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
    /// `None` leaves them listing the ledgers on every read.
    pub masking_marks: Option<rtdb_fold_persisted::ledger::erase_ledger::MaskingMarks>,
    /// The database's census read fence, which the writer honours when attached.
    pub census_fence_reader: Option<Arc<dyn crate::opener::CensusFenceReader>>,
    /// Where the writer stages Amendment 7 row-deadline index pages, when attached.
    pub row_deadline_store: Option<rtdb_store::register::RegisterStore>,
    pub fence_registers: Option<Arc<dyn fences::FenceRegisters>>,
    pub principal_revocations: Option<Arc<dyn fences::PrincipalRevocationReader>>,
    /// The hosted resolver used to construct the owner database runtime.
    pub owner_pools: Option<Arc<dyn crate::OwnerPoolResolver>>,
    /// The node's reclaim incident counters.
    pub incidents: Arc<dyn rtdb_observe::IncidentSink>,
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
    /// The number of shards the database runs, home included (SHARD-v1 §0). At 1, the default, its writer is today's and
    /// no shard runtime is built; above 1, [`plane::Plane::start`] hands the seated log to home, which appends
    /// every shard's frames (stage 1).
    pub shards: std::num::NonZeroU32,
    pub database_runtimes: crate::runtime::DatabaseRuntimes,
    /// The shard runtime this database's writer starts when it runs more than one shard (SHARD-v2 §2): the one the node
    /// seats every database with, N = 1 included, where it starts nothing.
    pub plane: Arc<dyn plane::Plane>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role {
    Follower,
    Writer(WriterEpoch),
}

/// The Writer epoch this database appends under: the epoch its own seal of the head installed.
/// The keepers fence it; nothing here can renew it.
#[derive(Clone, Copy)]
pub struct AppendAuthority {
    epoch: WriterEpoch,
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
            return Err(Anomaly::from_code(crate::errors::LOG_FLUSH_PRESSURE,
                "The retained log needs a flush cut before accepting another append"));
        }
        Ok(())
    }

    /// Counts `bytes` a batch sent and not yet acknowledged as retained, so a batch prepared behind it is admitted
    /// against the log as it will be once every batch in flight lands.
    fn charged(&mut self, bytes: u64) {
        if let Some(retained) = &mut self.retained_bytes {
            *retained = retained.saturating_add(bytes);
        }
    }
}

struct Speculation {
    writer_epoch: AppendAuthority,
    pipeline: SpeculativeHead,
    keeper_time: rtdb_log::KeeperTime,
    /// Paces owner-read Beacons after seating, committing a batch or appending a Beacon.
    idle_since: rtdb_effects::Tick,
    hold_gate: Option<Arc<rtdb_unit_store::crypt::lineage::hold_fence::HoldGate>>,
    /// Every record the writer appends reserves its `Lsn` here.
    next: Lsn,
    /// Grants every transaction its versions and time (SHARD-v1 §3 step 2).
    sequencer: Sequencer,
    acknowledged: Lsn,
    recovering: bool,
    flush_pressure: bool,
}

impl Speculation {
    /// Reserves the next log position for a record that is not a decision (`Pin`, `Beacon`, …).
    fn reserve(&mut self) -> Result<Lsn> {
        let at = self.next;
        self.next = next(at)?;
        Ok(at)
    }

    /// The grant of one arrived transaction: its version, its optional second slot, and its time. At N = 1 the
    /// sequencer is in process and follows this writer's next log position and its pipeline's predecessor, so the
    /// grant is the reservation of the next records. Nothing is taken until the decision appends ([`Self::took`]).
    fn grant_witnessed(
        &self, stream: FrameCoordinates, witnessed: &rtdb_log::Witnessed, commit_ts: Timestamp,
        window: rtdb_tx::time_window::TimeWindow,
    ) -> Result<Grant> {
        if stream.version(self.next)? <= self.sequencer.last() {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A witnessed decision must follow earlier reservations"));
        }
        let after = Predecessor { next_lsn: self.next, time: self.pipeline.grant_predecessor_time() };
        let floor = commit_ts.max(witnessed.upper()).max(witnessed.lower());
        let request = GrantRequest { window, ..GrantRequest::observed(floor, false) };
        self.sequencer.grant(stream, after, GlobalGate::Owner, &[request])?.pop()
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A grant answers every request"))
    }

    /// Takes `grant`'s versions, and the log positions they map to, if `decision` appends at them.
    fn took(&mut self, stream: FrameCoordinates, grant: Grant, decision: &Decision) -> Result<()> {
        if let Decision::Append { position, .. } = decision {
            if *position != grant.version.0 {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A decision appends at the version it was granted"));
            }
            // The grant followed `self.next`, with nothing reserved since: version − lsn is the stream's offset.
            stream.check_aligned(self.next, grant.version)?;
            self.sequencer.took(grant.last());
            self.next = next(stream.own_lsn(grant.last())?)?;
        }
        Ok(())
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
    catalogs: Catalogs,
    flush_cut: FlushCut,
    row_expiry: expiry::OwnerExpiry,
    /// Fails the next acknowledged entry's apply.
    #[cfg(test)]
    apply_fault: Option<Anomaly>,
    exact_mirror: Arc<std::sync::RwLock<Option<VerifiedExactState>>>,
    /// The erase ledgers of this database's lineage chain as last read, which every head it hands out reads under.
    erasure_reader: Arc<rtdb_fold_persisted::ledger::erase_ledger::ErasureReader>,
    applied: tokio::sync::watch::Sender<Lsn>,
    /// The highest restorable floor position this writer raised its head to, which a change feed waits on (wave 46
    /// R6): every floor raise of an awake database is this writer's.
    restorable_floor: tokio::sync::watch::Sender<u64>,
    on_progress: Arc<std::sync::Mutex<Option<Arc<dyn Fn() + Send + Sync>>>>,
    /// The shard runtime's state ([`plane::Plane`]), while the seated writer runs more than one shard (SHARD-v1 §0); `None` at N = 1.
    plane_state: Option<Box<dyn std::any::Any + Send + Sync>>,
    seated_access: runtime::SeatedAccess,
    requested_shards: std::num::NonZeroU32,
    /// The reads pinned on this database's retention at N = 1 (SHARD-v2 ix-interface 2); at N > 1 each shard holds its own.
    read_pins: Arc<read_pins::ReadPins>,
    /// The reservation book of a database of one shard (SHARD-v2 R40); at N > 1 home's durable book answers instead.
    turns: Arc<turns::LocalTurns>,
}

impl WriterCore {
    pub fn options(&self) -> &WriterOptions { &self.options }

    #[cfg(feature = "test-support")]
    pub fn fixture_options(&mut self) -> &mut WriterOptions { &mut self.options }

    #[cfg(feature = "test-support")]
    pub fn fixture_install_committed(&mut self, state: Committed) { self.install_committed(state); }

    pub fn segment_log(&self) -> &SegmentLog { &self.db_log }

    #[cfg(feature = "test-support")]
    pub fn fixture_replace_seated_log(&mut self, seat: rtdb_log::segment_log::SeatedLog) {
        self.db_log = self.db_log.seated(seat);
    }

    pub fn unit_store(&self) -> &Arc<UnitStore> { &self.store }

    pub fn catalogs(&self) -> &Catalogs { &self.catalogs }

    pub fn erasure_reader(&self) -> &Arc<rtdb_fold_persisted::ledger::erase_ledger::ErasureReader> {
        &self.erasure_reader
    }

    pub fn unpublished_budget(&self) -> &Arc<UnpublishedBudget> { &self.write_state.unpublished }

    pub fn start_sharded_reads(&mut self) {
        self.write_state.writer = None;
        if let Some(state) = self.seat.health.ready_mut() {
            state.read_sharded();
        }
    }

    pub fn bind_seated_runtime(
        &self, reader: Arc<dyn runtime::SeatedRead>, turns: Arc<dyn turns::TurnAuthority>,
    ) -> Arc<runtime::SeatedBinding> {
        self.seated_access.bind(reader, turns)
    }

    pub fn seated_authority(&self) -> Option<AppendAuthority> { self.seat.epoch }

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
        let catalogs = Catalogs {
            head_extension: options.head_extension.unwrap_or(&rtdb_fold_persisted::BaseHead),
            batch_times: Arc::new(ForkBatchTimes),
            monotonic: Arc::clone(&options.monotonic),
            store: Arc::clone(&store), cache: Arc::clone(&options.page_cache), memory: Arc::clone(&options.memory),
            fold_meta_limits: options.fold_meta_limits, lineage_keys: options.lineage_keys.clone(),
            successors: options.successors.followed_successors(Arc::clone(&store), options.units.units().clone(), options.database),
        };
        let flush_cut = FlushCut::new(&options.limits, options.flush_max_age, Arc::clone(&options.memory));
        let unpublished = UnpublishedBudget::behind(options.limits, options.reclaim.erasure_behind(options.database))?;
        let seat = seat::WriterState::unseated(&options);
        let erasure_reader = Arc::new(rtdb_fold_persisted::ledger::erase_ledger::ErasureReader::new(
            Arc::clone(&store),
            options.domain.clone(),
            options.database,
            options.masking_marks.clone(),
        ));
        let limits = match &options.reservation_policy {
            crate::ReservationPolicy::Fixed(limits) => limits.map(|limits| limits.turn_limits()),
            crate::ReservationPolicy::Controlled(_) => None,
        };
        let turns = Arc::new(turns::LocalTurns::with_limits(limits));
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
            write_state: writer::WriteState::new(unpublished),
            catalogs,
            flush_cut,
            row_expiry: expiry::OwnerExpiry::default(),
            #[cfg(test)]
            apply_fault: None,
            exact_mirror: Arc::new(std::sync::RwLock::new(None)),
            erasure_reader,
            applied: tokio::sync::watch::channel(Lsn(0)).0,
            restorable_floor: tokio::sync::watch::channel(0).0,
            on_progress: Arc::new(std::sync::Mutex::new(None)),
            plane_state: None,
            seated_access: runtime::SeatedAccess::default(),
            requested_shards: std::num::NonZeroU32::MIN,
            read_pins: Arc::default(),
            turns,
        })
    }

    /// Creates the database's token keys; idempotent. Its units' keys
    /// need no creating here: a publication creates its keyring, and the fork family's lineage key, at its first upload.
    pub(crate) async fn create_keys(&self) -> Result<()> {
        self.token_keys.install(&self.options.token_key_service, 1).await.map(|_| ())
    }

    pub fn retained_log_bytes(&self) -> Option<u64> {
        self.seat.health.prefix().and_then(Committed::retained_bytes)
    }

    pub fn token_keys(&self) -> Arc<dyn TokenKeyRing> { Arc::clone(&self.tokens) }

    /// Has compaction keep the versions superseded within the last `window` of system time in this database's
    /// current files, from the record this appends on; refuses a window past [`rtdb_history::history_pin::MAX_HISTORY_WINDOW`].
    pub async fn set_history_window(&mut self, window: Duration) -> Result<()> {
        self.require_admitted(rtdb_tx::request::RequestKind::Write)?;
        let writer_epoch = self.authority()?;
        let micros = u64::try_from(window.as_micros()).unwrap_or(u64::MAX);
        let section = rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryWindow { micros })?.into_untyped();
        let meta = &self.state().transactions.head().meta;
        meta.fold_control(&section, meta.head().basis.position())?;
        self.writes().append_sections(writer_epoch, rtdb_history::Entry::new(vec![section])?).await?;
        self.flush_read().advance_history_floor(writer_epoch).await.map(drop)
    }

    pub(in crate::pipeline) async fn persist_census_snapshot(
        &self, writer_epoch: AppendAuthority, at: u64, census: &rtdb_fold_persisted::census::CensusFold,
    ) -> Result<rtdb_value::hash::Digest> {
        let publication = self.flush_read().publications_under(writer_epoch).publication();
        let (digest, keys) = rtdb_fold_persisted::catalog::write_census_snapshot(
            self.options.database, census, self.catalogs.lineage_keys.object_names(), &publication.store,
        ).await?;
        publication.keys.publish().await?;
        rtdb_unit_store::reclaim_ledger::CollectionRecords::new(self.store.as_ref()).claim_log_tail(self.options.database, at, &keys).await?;
        Ok(digest)
    }

    pub async fn edit_census_register(&mut self, declaration: rtdb_format::census::CensusRegister) -> Result<()> {
        self.require_admitted(rtdb_tx::request::RequestKind::Write)?;
        if self.is_sharded() {
            return self.plane().edit_census(self, declaration).await;
        }
        self.refresh().await?;
        let epoch = self.authority()?;
        let head = self.head();
        if head.meta.census_register() == &declaration { return Ok(()); }
        let previous = head.meta.census_register().version();
        let time = self.commit_time().await?;
        let census = head.rebuild_census_register(previous, declaration.clone(), time, &self.buffers, &self.options.memory, None).await?;
        let at = self.write_state.writer.as_ref().ok_or_else(rtdb_log::no_writer)?.next.0;
        let digest = self.persist_census_snapshot(epoch, at, &census).await?;
        let edit = rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::CensusRegisterEdit {
            previous, declaration,
        })?.into_untyped();
        let snapshot = rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::CensusSnapshot {
            entries: vec![rtdb_fold_persisted::sections::PersistedCensus {
                shard: rtdb_format::log_record::shard::ShardId::HOME, digest,
            }],
        })?.into_untyped();
        self.writes().append_sections(epoch, rtdb_history::Entry::new(vec![edit, snapshot])?).await?;
        self.flush_writer().flush().await?;
        self.flush_writer().publish_catalog(epoch).await?;
        Ok(())
    }

    /// The earliest system time from which an old-cut read is readable: the head image's folded history floor,
    /// [`rtdb_fold_persisted::catalog::FoldImage::read_floor`], the same on the writer and on every follower that has applied
    /// as far.
    pub fn history_floor(&self) -> Timestamp { self.state().transactions.head().catalog().fold().read_floor() }

    /// How far back in system time this database keeps superseded versions in its current files, as of its head;
    /// zero keeps only what is current.
    pub fn history_window(&self) -> Duration { self.state().transactions.head().meta.history_window() }

    pub fn monotonic(&self) -> Arc<dyn rtdb_effects::Monotonic> { Arc::clone(&self.options.monotonic) }

    /// The hosted resolver used when the owner database runtime is constructed.
    pub fn owner_pool_resolver(&self) -> Option<&Arc<dyn crate::OwnerPoolResolver>> {
        self.options.owner_pools.as_ref()
    }
    pub fn wall(&self) -> Arc<dyn rtdb_effects::WallClock> { Arc::clone(&self.options.wall) }

    pub fn database_id(&self) -> [u8; 16] {
        *self.options.database.as_bytes()
    }

    /// The pool serving reads the database's files through, confined to its fork family.
    pub fn buffers(&self) -> Arc<rtdb_unit_store::cache::BufferPool> {
        Arc::clone(&self.buffers)
    }

    pub fn role(&self) -> Role {
        self.write_state.writer
            .as_ref()
            .filter(|writer| !writer.recovering)
            .map_or(Role::Follower, |writer| Role::Writer(writer.writer_epoch.epoch))
    }

    /// The applied head: the live index over the current catalog, and the fold metadata.
    /// A cheap clone, read without refreshing; call `head_at` or `watch_applied` for freshness.
    pub fn head(&self) -> HeadState {
        let head = match self.seat.health.prefix() {
            Some(_) => self.durable_transactions().head().clone(),
            None => rtdb_fold_persisted::catalog::roots::empty(self.options.database, &self.catalogs),
        };
        self.erasure().masked(&head)
    }

    /// The head as of `at` (§2.8): the current catalog under the system-time cap of `at`, after replaying at least to its basis.
    pub async fn head_at(&mut self, at: Cut) -> Result<HeadState> {
        if at.basis.database_id() != self.database_id() {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::FOREIGN_BASIS, "The basis belongs to another database id"));
        }
        self.refresh().await?;
        let head = self.durable_transactions().head();
        if at.basis > head.cut().basis {
            return Err(Anomaly::from_code(crate::errors::CHANGE_BASIS_AHEAD,
                "The requested basis has not applied"));
        }
        Ok(self.erasure().masked(&HeadState::new(
            head.snapshot().clone().with_system_time_cap(Some(at.system_time))?,
            Arc::clone(head.catalog()),
            Arc::clone(&head.meta),
        )))
    }

    /// Settles what a previous writer left pending, installs this database's writer at the head and appends `first`
    /// as its first record, then raises the format floor and finishes a pending erasure.
    /// Registering under the new writer epoch ends every earlier one, so it collects what an earlier writer epoch uploaded and left
    /// unpublished (IDEAL §5), when one has left a tag.
    async fn start_writer(&mut self, writer_epoch: AppendAuthority, first: Option<rtdb_tx::log_entry::GenesisAppend>, birth_at: Option<Lsn>) -> Result<()> {
        self.writes().install_writer(writer_epoch)?;
        let started = async {
            if let Some(first) = first {
                self.writes().append_genesis(writer_epoch, first).await?;
            }
            if let Some(at) = birth_at {
                let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
                if let Some(registers) = &seat.log.scoped_heads
                    && registers.birth(&seat.log.db).await.map_err(rtdb_log::log_anomaly)?.is_none()
                {
                    // An append acknowledgment precedes the keepers advertising the commit.
                    // Open birth evidence after a fresh quorum confirms that position.
                    if self.db_log.head().await.map_err(segment_log_error)? < at {
                        return Err(rtdb_log::seal_pack::malformed());
                    }
                    let segment = seat.log.segment_holding(at).await.map_err(rtdb_log::log_anomaly)?
                        .ok_or_else(rtdb_log::seal_pack::malformed)?;
                    let birth = rtdb_log::sealed_frame::SealedBirth::from_batch(seat.log.frame_batch(&segment, at).await?)?;
                    registers.publish_birth(&birth).await.map_err(rtdb_log::log_anomaly)?;
                }
            }
            self.flush_read().register_roots(writer_epoch, None).await?;
            if rtdb_unit_store::reclaim_ledger::CollectionRecords::new(self.store.as_ref()).any_writer_claim_before(self.options.database, writer_epoch.epoch.0).await? {
                self.flush_read().collect_or_warn().await;
            }
            self.writes().admit_schemas(writer_epoch).await?;
            self.writes().admit_revocation_schemas(writer_epoch).await?;
            self.retire_staged_payload_keys().await?;
            // H.19 G4: a stopped writer's hold is first made the publication its committed erase owes, or removed; only then
            // does the owed entry publish, through that one instance.
            self.settle_previous_family_hold(writer_epoch).await?;
            self.erasure_work().finish_owed_erasure().await
        }.await;
        if started.is_err() {
            self.writes().withdraw_writer();
        }
        started
    }

    /// A lock-free mirror of the committed head, for reads that need not confirm the writer's epoch.
    pub fn exact_mirror(&self) -> ExactQuorumMirror {
        ExactQuorumMirror::new(self.seat.fresh.clone(), Arc::clone(&self.exact_mirror))
    }

    pub(crate) fn clear_exact_mirror(&self) {
        *self.exact_mirror.write().unwrap_or_else(|e| e.into_inner()) = None;
    }

    fn publish_exact_mirror(&self) {
        let next = self.seat.health.ready().map(|state| VerifiedExactState {
            database_id: self.database_id(),
            head: self.erasure().masked(self.durable_transactions().head()),
            committed_lsn: state.head,
            masking: self.exact_masking(),
        });
        *self.exact_mirror.write().unwrap_or_else(|e| e.into_inner()) = next;
    }

    pub async fn assign_follower(&mut self, owner: &Arc<()>) -> Result<()> {
        if self.write_state.writer.is_some() || self.seat.epoch.is_some() || self.seat.assigned_follower.strong_count() != 0 {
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
        let target_head = self.follower_state(owner)?.head;
        let mut catalogs = self.catalogs.clone();
        catalogs.store = Arc::new(catalogs.store.with_read_context(&rtdb_unit_store::ReadContext::new(rtdb_unit_store::IoClass::Replay)));
        let mut follower = match &self.seat.opening_root {
            Some(root) => rtdb_tx::follower::Follower::from_cold(
                root,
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
        }.with_handover(Arc::new(replay::FollowerReplay { runtimes: self.options.database_runtimes.clone(), protection: Arc::clone(&self.base_protection) }));
        if self.db_log.seat().is_some() && target_head > follower.position() {
            follower.catch_up_to(target_head).await?;
        }
        Ok(FollowerSeed {
            follower,
            services: Arc::new(runtime::FollowedServices {
                archive: crate::cut_evidence::ArchiveSource {
                    store: self.store.clone(), domain: self.options.domain.clone(), units: self.options.units.clone(),
                },
                protection: self.base_protection.clone(),
                owner_pools: self.owner_pool_resolver().cloned(),
                monotonic: self.monotonic(),
                buffers: self.buffers(),
                memory: self.options.memory.clone(),
                unpublished_bytes: self.options.limits.unpublished_bytes,
                erasure_reader: self.erasure_reader.clone(),
                erase_ledger_bytes: self.options.erase_ledger_bytes,
            }),
        })
    }

    pub fn request_shard_capacity(&mut self, capacity: std::num::NonZeroU32) {
        self.requested_shards = capacity;
    }

    pub fn requested_shard_capacity(&self) -> std::num::NonZeroU32 { self.requested_shards }

    /// Names the shards the runtime about to start runs (SHARD-v1 §0, SHARD-v2 R4).
    pub fn set_shards(&mut self, shards: std::num::NonZeroU32) { self.options.shards = shards; }

    /// Sets the shards this database runs (SHARD-v1 §0): read when its seat wakes, and by
    /// [`plane::Plane::start`], which refuses one shard. A database a node places runs one today.
    pub fn with_shards(mut self, shards: std::num::NonZeroU32) -> Self {
        self.requested_shards = shards;
        self
    }

    pub async fn recorded_census(
        &self, time: Option<Timestamp>,
    ) -> Result<rtdb_fold_persisted::census::Aggregate> {
        self.recorded_census_at(time).await.map(|(aggregate, _)| aggregate)
    }

    pub async fn recorded_census_at(
        &self, time: Option<Timestamp>,
    ) -> Result<(rtdb_fold_persisted::census::Aggregate, Timestamp)> {
        use rtdb_fold_persisted::census::Aggregate;

        let state = self.state();
        let home = state.transactions.head();
        let through = state.stream.version(state.head)?;
        let mut shard_heads = vec![home.clone()];
        shard_heads.extend(self.plane().shard_heads_through(self, home, state.head, through).await?);
        let time = time.unwrap_or_else(|| shard_heads.iter().map(|head| head.meta.census_fold().time()).max().unwrap_or(Timestamp::MIN));
        let moment_time = shard_heads.iter().map(|head| head.meta.census_fold().moment_time()).max().unwrap_or(Timestamp::MIN);
        let mut aggregate = Aggregate::empty(home.meta.census_register().clone());
        let masks = self.erasure_reader.current();
        for head in shard_heads {
            let mut fold = head.meta.census_fold().clone();
            fold.advance_at(time, moment_time)?;
            let catalog = head.snapshot().table_catalog();
            let placed_masks = head.meta.source_erasures(&masks);
            let totals = fold.aggregate_with_erases(head.snapshot().lineage_keys(), catalog.entries().map(|entry| &entry.table), &placed_masks)?;
            aggregate.merge(&totals)?;
        }
        Ok((aggregate, moment_time))
    }

    /// The width the database's durable Prepare supplies at writable open.
    /// Before Prepare, an admitted catalog still uses the base writer.
    pub fn placed_shards(&self) -> Option<std::num::NonZeroU32> {
        self.state().transactions.head().meta.placed_decide().prepared_width()
    }

    /// Starts the shard runtime of this seated writer for a database of `shards` shards, home included: the one
    /// constructor of it, which tests, the host's start from placement and an operator's first split all call
    /// (SHARD-v2 R4). Asked again for as many shards as it runs, it is done; for more, it is refused. A live cursor pin of the
    /// single-owner history is not a refusal: home resumes its holds from the pin register it starts over (R62).
    pub async fn start_shards_with(&mut self, shards: std::num::NonZeroU32) -> Result<()> {
        self.plane().start(self, shards).await
    }

    /// The lowest system time a pinned reader holds on this database's own retention: the bound its history floor and
    /// compaction horizon stay at or below. A database of shards holds home's pins here; each other shard's own
    /// database drops nothing a pin names (its roots publish the lowest floor).
    pub fn pinned_floor_time(&self) -> Option<Timestamp> {
        let sharded = if self.is_sharded() { self.plane().pinned_floor_time(self) } else { None };
        [self.read_pins.floor_time(), sharded].into_iter().flatten().min()
    }

    /// Pins this database's retention at `at` and returns the state it reads there: a database of one shard's
    /// [`ShardReads::pin_cut`] (SHARD-v2 ix-interface 2). Refused Busy `rtdb.shard/incomplete` while the writer has not
    /// applied `at`. The pin holds the system time of the head when it is the head `at` names, and every time otherwise.
    pub fn pin_read(&self, at: Version) -> Result<(read_pins::ReadPin, HeadState)> {
        let head = self.head();
        let cut = head.meta.head();
        if cut.basis.position() < at.0 {
            return Err(Anomaly::from_code(crate::errors::INCOMPLETE, "The writer has not applied the version a pin names")
                .with_context("version", at.0.into()));
        }
        let time = if cut.basis.position() == at.0 { cut.system_time } else { Timestamp::MIN };
        Ok((self.read_pins.pin(at, time), head))
    }

    /// Brings the database's merged view of home's log through the frame at `position`, which home has appended: a
    /// read of that frame's evidence (an adapter submission's Exact seal) finds it at the position its stream map
    /// gives. A view that maps it already reads nothing.
    pub async fn applied_through(&mut self, position: u64) -> Result<()> {
        if self.state().home.lsn(Version(position)).is_some() || !self.state().sharded() {
            return Ok(());
        }
        self.refresh().await
    }

    pub fn follower_state(&self, owner: &Arc<()>) -> Result<&Committed> {
        self.require_locally_clear()?;
        if !self.seat.assigned_follower.ptr_eq(&Arc::downgrade(owner)) || self.write_state.writer.is_some() {
            return Err(follower_unavailable());
        }
        self.seat.health.prefix().ok_or_else(follower_unavailable)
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
        if let Ok(floor) = rtdb_log::restorable_floor::RestorableFloor::from_head(head) {
            self.restorable_floor.send_if_modified(|seen| {
                let raised = floor.position > *seen;
                if raised { *seen = floor.position; }
                raised
            });
        }
    }

    /// Lets the placement schedule its writer visit on apply or flush pressure without a watch task.
    pub fn on_local_progress(&mut self, notify: impl Fn() + Send + Sync + 'static) {
        *self.on_progress.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Arc::new(notify));
    }

    fn configure_frame_runtime(&mut self, head: &rtdb_fold_persisted::history::DbHead) {
        let protection: Arc<dyn rtdb_log::segment_log::commitment::RecordProtection> =
            match self.options.database_runtimes.agreement(head) {
                Some(agreement) => Arc::new(self.base_protection.with_agreement(agreement)),
                None => self.base_protection.clone(),
            };
        self.db_log = self.db_log.clone().with_record_protection(protection);
    }

    pub fn stream_protection(&self, agreement: &'static dyn crate::record_protection::FrameAgreement)
        -> Arc<dyn rtdb_log::segment_log::commitment::RecordProtection>
    {
        Arc::new(self.base_protection.with_agreement(agreement))
    }

    /// Captures the seated stream at the writer's quiescent order point for runtime construction.
    pub fn seated_stream(&self, agreement: &'static dyn crate::record_protection::FrameAgreement) -> Result<crate::runtime::SeatedStream> {
        use crate::runtime::{SeatedPrefix, SeatedStream};

        let Role::Writer(epoch) = self.role() else { return Err(no_writer()) };
        let state = self.state();
        let (head, stream) = (state.head, state.stream);
        let last = match state.stream_top() {
            Some(last) => last,
            None => stream.version(head)?,
        };
        let home_version = if state.sharded() {
            state.home.last().map(|(_, version)| version)
        } else {
            None
        };
        Ok(SeatedStream {
            log: self.db_log.clone().with_record_protection(self.stream_protection(agreement)),
            epoch,
            prefix: SeatedPrefix {
                through: head,
                coordinates: stream,
                last_version: last,
                home_version,
                control_tail: state.control_tail(),
                durable: self.durable_transactions().clone(),
            },
            archive: crate::cut_evidence::ArchiveSource {
                store: self.store.clone(), domain: self.options.domain.clone(), units: self.options.units.clone(),
            },
            hold_gate: self.seated_hold_gate(),
            census_fence_reader: self.options.census_fence_reader.clone(),
            deadline_store: self.options.row_deadline_store.clone(),
            due_reporter: self.options.due_reporter.clone(),
            memory: self.options.memory.clone(),
            tokens: self.token_keys(),
            buffers: self.buffers(),
            unpublished: self.write_state.unpublished.clone(),
            erasure_reader: self.erasure_reader.clone(),
            domain_objects: self.options.domain_objects.clone(),
            erase_ledger_bytes: self.options.erase_ledger_bytes,
            legal_erasure_bound: self.options.legal_erasure_bound,
        })
    }

    /// Lets the seated reader interpret the stream just handed to the selected runtime.
    pub fn bind_stream_agreement(&mut self, agreement: &'static dyn crate::record_protection::FrameAgreement) {
        self.db_log = self.db_log.clone().with_record_protection(self.stream_protection(agreement));
    }

    fn install_committed(&mut self, state: Committed) {
        self.configure_frame_runtime(&state.transactions.head().meta);
        let state = state.with_frame_facts(self.db_log.facts()).with_placed_replay(self.options.database_runtimes.placed_replay());
        let head = state.head;
        let advanced = self.applied.send_if_modified(|applied| std::mem::replace(applied, head) != head);
        self.write_state.unpublished.set_live(state.transactions.head().live().live_batch_bytes());
        self.seat.health = seat::Health::Ready(state);
        self.publish_exact_mirror();
        if advanced {
            let notify = self.on_progress.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone();
            if let Some(notify) = notify {
                notify();
            }
        }
    }

    /// The number this database's log is traced under: its database id.
    pub fn log_number(&self) -> u128 {
        self.db_log.number()
    }

    pub fn retained_floor(&self) -> Option<Lsn> {
        self.seat.health.prefix().map(|state| state.floor)
    }

    pub fn state(&self) -> &Committed {
        self.seat.health.prefix()
            .expect("operation requires a recovered prefix")
    }

    pub fn durable_transactions(&self) -> &TransactState {
        let replay = &self.state().transactions;
        self.write_state.writer
            .as_ref()
            .map(|writer| writer.pipeline.durable())
            .filter(|durable| durable.head().cut() == replay.head().cut())
            .unwrap_or(replay)
    }

    #[track_caller]
    pub fn authority(&self) -> Result<AppendAuthority> {
        self.require_locally_clear()?;
        if let Some(writer) = self.write_state.writer.as_ref().filter(|writer| !writer.recovering) {
            return Ok(writer.writer_epoch);
        }
        tracing::debug!(database = %self.options.database, caller = %std::panic::Location::caller(),
            local_epoch = ?self.write_state.writer.as_ref().map(|writer| writer.writer_epoch.epoch),
            log_epoch = ?self.seat.health.prefix().map(|state| state.epoch),
            recovering = self.write_state.writer.as_ref().is_some_and(|writer| writer.recovering), "Log writer refused authority");
        Err(no_writer())
    }

    /// An admitted operation continues only while the writer it was admitted under is still this database's writer.
    fn require_authority(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        if self.write_state.writer.as_ref().is_none_or(|writer| writer.writer_epoch.epoch != writer_epoch.epoch) {
            return Err(no_writer());
        }
        Ok(())
    }

    pub(super) fn keeper_time_source(&self) -> Option<rtdb_log::KeeperTime> {
        if let Some(writer) = &self.write_state.writer {
            return Some(writer.keeper_time.clone());
        }
        if let Some(seat) = self.db_log.seat() {
            return Some(rtdb_log::KeeperTime::seated(seat));
        }
        self.seat.fresh.as_ref().map(|fresh| rtdb_log::KeeperTime::new(fresh.log()))
    }

    /// Keeper-witnessed time, asked after this call began: an after-T judgement needs `lower() >= T`, a before-T one
    /// `upper() < T`.
    pub async fn keeper_time(&self) -> Result<rtdb_log::Witnessed> {
        let keepers = self.keeper_time_source().ok_or_else(no_writer)?;
        keepers.witness().await
    }

    /// The database followed by its lineage chain through `ancestors`, nearest first, declared losses included, read
    /// from the domain's objects.
    pub async fn chain_of(&self, ancestors: Vec<Uuid>) -> Result<Vec<Uuid>> {
        rtdb_maintenance::jobs::lineage_chain(self.options.domain_objects.as_ref(), self.options.database, ancestors).await
    }

    /// Whether some erase ledger of the database's lineage chain through `ancestors` holds an entry newer than
    /// `planned`, so that a job planned against `planned` may carry versions that entry erases into a new object.
    pub async fn ledger_overtaken(&self, ancestors: Vec<Uuid>, planned: &rtdb_fold_core::erasure::LedgerMark) -> Result<bool> {
        let chain = self.chain_of(ancestors).await?;
        rtdb_fold_persisted::ledger::erase_ledger::overtaken(self.options.domain_objects.as_ref(), &self.options.domain, &chain, planned).await
    }

    /// Reads this database's durable census read fence, if a census fence reader is attached.
    pub(super) async fn read_census_fence(&self) -> Result<Timestamp> {
        let Some(reader) = self.options.census_fence_reader.as_ref() else {
            return Ok(Timestamp::MIN);
        };
        let Some(seat) = self.db_log.seat() else {
            return Ok(Timestamp::MIN);
        };
        let cell = rtdb_store::register::Cell::new(seat.log.db.cell.as_str());
        let db = rtdb_store::register::Db(self.options.database);
        Ok(reader.read(&cell, db).await?.map_or(Timestamp::MIN, Timestamp))
    }

    /// Keeper-witnessed commit timestamp for the next batch, monotonic across census moments and the durable read fence.
    pub async fn commit_time(&self) -> Result<Timestamp> {
        let witnessed = self.keeper_time().await?.upper();
        self.commit_time_at(witnessed).await
    }

    async fn commit_time_at(&self, witnessed: Timestamp) -> Result<Timestamp> {
        let fence = self.read_census_fence().await?;
        let previous = self.write_state.writer.as_ref()
            .map(|writer| writer.pipeline.meta().census_fold().moment_time())
            .unwrap_or_else(|| self.state().transactions.head().meta.census_fold().moment_time());
        Ok(witnessed.max(fence).max(previous))
    }
}

fn follower_unavailable() -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::FOLLOWER_UNAVAILABLE, "An exclusive local Multi follower is required")
}

/// Passive follower fold and read services handed to the replica.
pub struct FollowerSeed {
    pub follower: rtdb_tx::follower::Follower,
    pub services: Arc<runtime::FollowedServices>,
}

fn missing_receipt() -> Anomaly {
    Anomaly::from_code(
        crate::errors::MISSING_RECEIPT,
        "The committed transaction did not produce a receipt",
    )
}


#[cfg(test)]
mod tests;


struct ForkBatchTimes;

#[async_trait::async_trait]
impl rtdb_fold_persisted::catalog::roots::ForkBatchTime for ForkBatchTimes {
    async fn version_at(
        &self, head: &HeadState, storage: &Arc<rtdb_unit_store::cache::BufferPool>, time: Timestamp,
    ) -> Result<Version> {
        rtdb_fold_persisted::persisted::batch_at(head, storage, time).await
    }
}
