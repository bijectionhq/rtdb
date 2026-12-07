use rtdb_log::AppliedWatch;
use rtdb_log::no_writer;
use rtdb_fold_persisted::exact_mirror::{ExactQuorumMirror, VerifiedExactState};
use std::{sync::Arc, time::Duration};

use rtdb_unit_store::crypt::{database_keys::DatabaseKeys, token_keys::StoredTokenKeys, tokens::TokenAuthority};
use rtdb_format::log_record::Record;
use rtdb_fold_persisted::head::HeadState;
use rtdb_fold_persisted::table_catalog::{Limits, UnpublishedBudget};
use rtdb_store::read::KeyRange;
use rtdb_value::coord::TimedCut as Cut;
use rtdb_fold_persisted::meta::{FoldMetaView, FoldMetaEffect};
use logkeeper_contract::Lsn;
use rtdb_unit_store::ObjectStore;
use rtdb_tx::transact::{
    Decision, TransactPipeline, TransactState, TransactionRecord,
};
use {rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp, coord::Version, coord::Cut as Basis}, rtdb_budget::memory::MemoryBudget};
use uuid::Uuid;

use {rtdb_value::coord::WriterEpoch, rtdb_log::segment_log::{SegmentLog, segment_log_error, next}};

use rtdb_fold_persisted::catalog::roots::Catalogs;

use rtdb_log::segment_log::Entry;
use rtdb_tx::replay::{Committed, StreamMap};

mod admission;
pub(crate) mod flush;
mod format_gate;
pub use format_gate::{FORMAT_GATE_CLOSED, FormatGate};
mod grant;
pub use grant::{Drained, EquivocationReport, Narrowing, SeatGrant};
mod funded;
mod reclaim;
mod custody;
mod erase_ledger;
pub(crate) mod erasure;
mod erase_port;
pub use erase_port::EraseSite;
mod erase_predicate;
mod obligations;
mod obligation_sink;
pub(crate) mod fork;
pub mod adapter_submit;
pub(crate) mod cut_evidence;
pub mod ingest;
pub mod backup;
pub mod restore;
pub(crate) mod seat;
pub use seat::Roll;
mod park;
pub use park::ColdParked;
mod fresh;
#[cfg(test)]
pub(crate) mod test_support;
pub(crate) mod writer;
mod sequencer;
pub mod shard;
use sequencer::{GlobalGate, Grant, GrantRequest, Predecessor, Sequencer};
mod store_floor;
pub mod suspension;
mod quarantine;
#[path = "replay.rs"]
mod replay;
pub(crate) mod store_hold;
mod timed_store;
pub use flush::Parked;
use flush::FlushCut;
pub use flush::page_cache;
pub use erase_predicate::PREDICATE_READ_BYTES;
pub use writer::{PlannedPublisher, WriterHandle, WriterStatus};
pub use reclaim::ReclaimedKeys;
pub use timed_store::{TimedStoreAppend, TimedStoreAuthorizer, TimedStoreCommitment, TimedStoreReceipt};
pub use store_hold::StoreReadTurn;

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
    pub runtime_clock: &'static dyn rtdb_budget::runtime::HostClock,
    pub database: Uuid,
    /// The bound on this node's clock error, an ordering hint for the Store ordering clock and nothing else.
    /// Visibility, expiry, deletion and admission take keeper-witnessed time (`Log::witness`), never this bound.
    pub drift_micros: i64,
    /// The bounds of this database's writer memory (bounded-writer-cutover §1).
    pub limits: Limits,
    /// The caps on the fold metadata's maps.
    pub fold_meta_limits: rtdb_fold_persisted::meta::FoldMetaLimits,
    /// The oldest a live batch may grow before a flush cut writes it out.
    pub flush_max_age: Duration,
    /// The node budget the flush and the prefetched read sets charge.
    pub memory: Arc<MemoryBudget>,
    /// The node budget the database's buffer pool, over `units`, shares with every other database's.
    pub buffer_budget: Arc<rtdb_unit_store::cache::CacheBudget>,
    /// Replaces the keeper-witnessed interval timed and funded writes are decided on, for a simulation that drives
    /// time itself.
    pub time_witnesses: Option<Arc<dyn rtdb_log::WitnessSource>>,
    /// The domain's key service narrowed to this database, which holds its token keys.
    pub token_key_service: DatabaseKeys,
    /// This database's custody group keys, in the key home under its fork family's lineage.
    pub custody_keys: Arc<dyn rtdb_unit_store::crypt::CustodyKeys>,
    /// The most erases of this database that may wait for their erase job before a new one is refused
    /// `Overloaded{erase}`.
    pub erase_backlog: usize,
    /// The most bytes this database holds of its lineage chain's erase ledgers, counted at
    /// [`erase_ledger::SUBJECT_BYTES`](rtdb_fold_persisted::ledger::erase_ledger::SUBJECT_BYTES) per erased iid. A chain whose ledgers
    /// hold more is refused `Overloaded{erase}` at each refresh until compaction of the chain's databases, or fewer
    /// erases, bring it back under.
    pub erase_ledger_bytes: u64,
    /// How long an adapter receipt answers a retry, by the keeper-witnessed lower bound on now; the database's readable
    /// history window caps it.
    pub adapter_receipt_retention: Duration,
    /// `T_INFLIGHT`: past an erase's admission time plus this, work whose masks miss the erase is refused
    /// `rtdb/erased-since-basis`; the erase's receipt states it.
    pub erase_inflight: rtdb_fold_persisted::meta::erase_inflight::EraseInflight,
    /// The domain's units confined to the database's fork family, which every read the database makes goes through
    /// and a writer seals its publications under.
    pub units: rtdb_unit_store::unit_store::LineageStore,
    /// The storage domain, whose objects the database's erase ledger is named under.
    pub domain: String,
    /// The control plane's due items, armed before each commit that changes the database's obligations is acknowledged.
    pub obligation_sink: Option<Arc<dyn rtdb_store::directory::obligations::ObligationSink>>,
    /// The writer's sole upward call to report its whole `DueSet` as of a `ReportPosition` (Pass C §1.4, T16).
    pub due_reporter: Option<Arc<dyn crate::due::DueReporter>>,
    /// The pool's format gate, which a writer's format may not run past.
    pub format_gate: Option<Arc<dyn FormatGate>>,
    /// The storage domain the database lives in, whose collection erases the ancestor copies its erases supersede.
    pub domain_storage: crate::domain::DomainStorage,
    /// The key of the database's lineage, which every iid it writes or reads is derived under.
    pub lineage_keys: rtdb_keys::lineage::LineageKeys,
    /// The number of shards the database runs, home included (SHARD-v1 §0). At 1, the default, its writer is today's and
    /// no shard runtime is built; above 1, [`MultiDatabase::shard_runtime`] hands the seated log to home, which appends
    /// every shard's frames (stage 1).
    pub shards: std::num::NonZeroU32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role {
    Follower,
    Writer(WriterEpoch),
}

/// The Writer epoch this database appends under: the epoch its own seal of the head installed.
/// The keepers fence it; nothing here can renew it.
#[derive(Clone, Copy)]
struct AppendAuthority {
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
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/log-flush-pressure",
                "The retained log needs a flush cut before accepting another append"));
        }
        Ok(())
    }
}

struct Speculation {
    writer_epoch: AppendAuthority,
    pipeline: TransactPipeline,
    keeper_time: rtdb_log::KeeperTime,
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

    /// The grant of one arrived transaction: its version, the next one for its terminal record, and its time. At
    /// N = 1 the sequencer is in process and follows this writer's next log position and its pipeline's predecessor,
    /// so the grant is the reservation of the next records. Nothing is taken until the decision appends
    /// ([`Self::took`]).
    fn grant(&self, stream: StreamMap, request: GrantRequest) -> Result<Grant> {
        let predecessor = self.pipeline.predecessor();
        let after = Predecessor {
            next_lsn: self.next,
            time: (predecessor.basis.position() > 0).then_some(predecessor.system_time),
        };
        self.sequencer.grant(stream, after, GlobalGate::Owner, &[request])?.pop()
            .ok_or_else(|| Anomaly::fault("rtdb/transaction-order", "A grant answers every request"))
    }

    fn grant_witnessed(&self, stream: StreamMap, witnessed: &rtdb_log::Witnessed) -> Result<Grant> {
        let version = stream.version(self.next)?;
        if version <= self.sequencer.last() {
            return Err(Anomaly::fault("rtdb/transaction-order", "A witnessed decision must follow earlier reservations"));
        }
        Ok(Grant {
            version, terminal: None, time: self.pipeline.assign_witnessed_time(witnessed), fallback: None,
            shard: rtdb_format::log_record::shard::ShardId::HOME,
            epoch: self.writer_epoch.epoch.0, home_epoch: self.writer_epoch.epoch,
        })
    }

    /// Takes `grant`'s versions, and the log positions they map to, if `decision` appends at them.
    fn took(&mut self, stream: StreamMap, grant: Grant, decision: &Decision) -> Result<()> {
        if let Decision::Append { position, .. } = decision {
            if *position != grant.version.0 {
                return Err(Anomaly::fault("rtdb/transaction-order", "A decision appends at the version it was granted"));
            }
            if (grant.shard, grant.epoch, grant.home_epoch) != (rtdb_format::log_record::shard::ShardId::HOME, self.writer_epoch.epoch.0, self.writer_epoch.epoch) {
                return Err(Anomaly::fault("rtdb/transaction-order", "A grant names this writer's shard and epochs"));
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
pub struct MultiDatabase {
    options: MultiOptions,
    db_log: SegmentLog,
    /// `options.units`, as an object store.
    store: Arc<dyn ObjectStore>,
    /// The pool prefetch, queries and serving read the database's files through, over `store`.
    buffers: Arc<rtdb_unit_store::cache::BufferPool>,
    clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    seat: seat::WriterState,
    custody: custody::Custody,
    write_state: writer::WriteState,
    catalogs: Catalogs,
    flush_cut: FlushCut,
    /// Fails the next acknowledged entry's apply.
    #[cfg(test)]
    apply_fault: Option<Anomaly>,
    exact_mirror: Arc<std::sync::RwLock<Option<VerifiedExactState>>>,
    /// The erase ledgers of this database's lineage chain as last read, which every head it hands out reads under.
    ledger_reads: rtdb_fold_persisted::ledger::erase_ledger::LedgerReads,
    applied: tokio::sync::watch::Sender<u64>,
    on_progress: Option<Box<dyn Fn() + Send + Sync>>,
    reader_leases: store_hold::ReaderLeases,
    /// The stage-1 shard runtime, while the seated writer runs more than one shard (SHARD-v1 §0); `None` at N = 1.
    sharded: Option<Box<shard::Sharded>>,
}

impl MultiDatabase {
    /// A database over `db_log`, through `DomainStorage`. It only reads until [`crate::SeatLifecycle::open_writer`] seats it.
    pub(crate) fn open(
        options: MultiOptions,
        db_log: SegmentLog,
        clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    ) -> Result<Self> {
        if options.drift_micros < 0 {
            return Err(Anomaly::incorrect("rtdb/invalid-clock-drift", "The clock drift bound is negative"));
        }
        let store = options.units.store();
        let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::with_budget(Arc::clone(&store), Arc::clone(&options.buffer_budget)));
        let token_keys = Arc::new(StoredTokenKeys::new(
            Arc::clone(&store), options.database.simple().to_string(), options.token_key_service.domain(), 1,
        ));
        let tokens = TokenAuthority::new(options.database, Arc::clone(options.token_key_service.service()), options.token_key_service.domain(), token_keys.clone())
            .with_custody_keys(Arc::clone(&options.custody_keys));
        let catalogs = Catalogs {
            batch_times: Arc::new(ForkBatchTimes),
            clock: options.runtime_clock,
            store: Arc::clone(&store), cache: Arc::clone(options.domain_storage.page_cache()), memory: Arc::clone(&options.memory),
            fold_meta_limits: options.fold_meta_limits, lineage_keys: options.lineage_keys.clone(),
            successors: options.domain_storage.followed_successors(Arc::clone(&store), options.units.units().clone(), options.database),
        };
        let flush_cut = FlushCut::new(&options.limits, options.flush_max_age, Arc::clone(&options.memory));
        let unpublished = UnpublishedBudget::new(options.limits)?;
        let seat = seat::WriterState::unseated(&options);
        let decision_clock = Arc::new(rtdb_tx::WitnessDecisionClock::new(Arc::clone(&seat.time_witnesses), *options.database.as_bytes()));
        Ok(Self {
            db_log,
            options,
            store,
            buffers,
            clock,
            seat,
            custody: custody::Custody::new(token_keys, tokens),
            write_state: writer::WriteState::new(unpublished, decision_clock),
            catalogs,
            flush_cut,
            #[cfg(test)]
            apply_fault: None,
            exact_mirror: Arc::new(std::sync::RwLock::new(None)),
            ledger_reads: rtdb_fold_persisted::ledger::erase_ledger::LedgerReads::default(),
            applied: tokio::sync::watch::channel(0).0,
            on_progress: None,
            reader_leases: store_hold::ReaderLeases::default(),
            sharded: None,
        })
    }

    /// Creates the database's token keys; idempotent. Its units' keys
    /// need no creating here: a publication creates its keyring, and the fork family's lineage key, at its first upload.
    pub(crate) async fn create_keys(&self) -> Result<()> {
        self.custody.create_keys(&self.options.token_key_service).await
    }

    pub fn retained_log_bytes(&self) -> Option<u64> {
        self.seat.health.prefix().and_then(Committed::retained_bytes)
    }

    pub fn token_authority(&self) -> TokenAuthority { self.custody.tokens().clone() }

    /// Has compaction keep the versions superseded within the last `window` of system time in this database's
    /// current files, from the record this appends on; refuses a window past [`rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW`].
    pub async fn set_history_window(&mut self, window: Duration) -> Result<()> {
        self.require_admitted(false)?;
        let writer_epoch = self.authority()?;
        let micros = u64::try_from(window.as_micros()).unwrap_or(u64::MAX);
        let effect = FoldMetaEffect::SetHistoryWindow { micros };
        self.state().transactions.head().meta.apply(effect)?;
        self.writes().append_control(writer_epoch, Record::HistoryWindow { micros }).await?;
        self.flush_read().advance_history_floor(writer_epoch).await.map(drop)
    }

    pub(in crate::multi) async fn persist_census_snapshot(
        &self, writer_epoch: AppendAuthority, at: u64, census: &rtdb_fold_persisted::census::CensusFold,
    ) -> Result<rtdb_budget::kernel::Digest> {
        let publication = self.flush_read().publications_under(writer_epoch).publication();
        let (digest, keys) = rtdb_fold_persisted::pages::write_census_snapshot(
            self.options.database, census, self.catalogs.lineage_keys.object_names(), &publication.store,
        ).await?;
        publication.keys.publish().await?;
        rtdb_unit_store::unrooted::record(self.store.as_ref(), self.options.database, at, &keys).await?;
        Ok(digest)
    }

    pub async fn edit_census_register(&mut self, declaration: rtdb_format::census::CensusRegister) -> Result<()> {
        self.require_admitted(false)?;
        if self.sharded.is_some() {
            return self.edit_sharded_census(declaration).await;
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
        let census = vec![rtdb_format::log_record::PersistedCensus { shard: rtdb_format::log_record::shard::ShardId::HOME, digest }];
        self.writes().append_control(epoch, Record::CensusRegister { previous, declaration, census }).await?;
        self.flush_writer().flush().await?;
        self.flush_writer().publish_catalog(epoch).await?;
        Ok(())
    }

    /// The earliest system time from which an old-cut read is readable: the head image's folded history floor,
    /// [`rtdb_fold_persisted::pages::FoldImage::read_floor`], the same on the writer and on every follower that has applied
    /// as far.
    pub fn history_floor(&self) -> Timestamp { self.state().transactions.head().catalog.fold().read_floor() }

    /// How far back in system time this database keeps superseded versions in its current files, as of its head;
    /// zero keeps only what is current.
    pub fn history_window(&self) -> Duration { self.state().transactions.head().meta.history_window() }

    /// Custody groups are keyed in the key home, by their fork family's lineage.
    pub fn with_row_custody(mut self) -> Result<Self> {
        self.custody.hold_rows();
        Ok(self)
    }

    pub fn supports_row_custody(&self) -> bool { self.custody.holds_rows() }

    pub async fn erase_rows(&mut self, request: rtdb_tx::adapter_erase::EraseRows) -> Result<rtdb_tx::adapter_erase::ErasedRows> {
        let erasure = Arc::clone(&self.options.domain_storage.options().adapter_erasure);
        erasure.erase(self, request).await
    }

    pub fn runtime_clock(&self) -> &'static dyn rtdb_budget::runtime::HostClock { self.options.runtime_clock }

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
            return Err(Anomaly::incorrect("rtdb/foreign-basis", "The basis belongs to another database id"));
        }
        self.refresh().await?;
        let head = self.durable_transactions().head();
        if at.basis > head.cut().basis {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/change-basis-ahead",
                "The requested basis has not applied"));
        }
        Ok(self.erasure().masked(&HeadState {
            snapshot: head.snapshot.clone().with_system_time_cap(Some(at.system_time))?,
            catalog: Arc::clone(&head.catalog),
            meta: Arc::clone(&head.meta),
        }))
    }

    /// Settles what a previous writer left pending, installs this database's writer at the head and appends `first`
    /// as its first record, then raises the format floor, finishes a pending erasure and destroys revoked custody keys.
    /// Registering under the new writer epoch ends every earlier one, so it collects what an earlier writer epoch uploaded and left
    /// unpublished (IDEAL §5), when one has left a tag.
    async fn start_writer(&mut self, writer_epoch: AppendAuthority, first: Option<Record>, birth_at: Option<Lsn>) -> Result<()> {
        self.options.domain_storage.placed_reclaim(self.options.database)?.install_writer(writer_epoch.epoch.0).await?;
        self.recover_reclaim_history(writer_epoch).await?;
        self.writes().refuse_pending(writer_epoch).await?;
        self.writes().install_writer(writer_epoch)?;
        let started = async {
            if let Some(first) = first {
                self.writes().append_control(writer_epoch, first).await?;
            }
            if let Some(at) = birth_at {
                let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
                if let Some(registers) = &seat.log.scoped_heads
                    && registers.birth(&seat.log.db).await.map_err(rtdb_log::log_anomaly)?.is_none()
                {
                    let segment = seat.log.segment_holding(at).await.map_err(rtdb_log::log_anomaly)?
                        .ok_or_else(rtdb_log::seal_pack::malformed)?;
                    let birth = rtdb_log::sealed_frame::SealedBirth::from_batch(seat.log.frame_batch(&segment, at).await?)?;
                    registers.publish_birth(&birth).await.map_err(rtdb_log::log_anomaly)?;
                }
            }
            self.flush_read().register_roots(writer_epoch, None).await?;
            if rtdb_unit_store::upload_tags::any_before(self.store.as_ref(), self.options.database, writer_epoch.epoch.0).await? {
                self.flush_read().collect_or_warn().await;
            }
            self.writes().raise_format_floor(writer_epoch).await?;
            self.erasure_work().finish_pending_erasure().await?;
            self.erasure_work().revoke_custody_keys().await.map(drop)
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
            committed_head: state.head.0,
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
        // A follower assigned afresh replays each shard afresh.
        self.seat.follower_shards.clear();
        Ok(())
    }

    /// The assigned follower's applied head.
    pub fn follower_head(&self, owner: &Arc<()>) -> Result<HeadState> {
        let state = self.follower_state(owner)?;
        Ok(self.erasure().masked(state.transactions.head()))
    }

    /// Sets the shards this database runs (SHARD-v1 §0): read when its seat wakes, and by
    /// [`start_shards`](Self::start_shards), which refuses one shard. A database a node places runs one today.
    pub fn with_shards(mut self, shards: std::num::NonZeroU32) -> Self {
        self.options.shards = shards;
        self
    }

    /// The assigned follower's head of every shard (SHARD-v1 §4), home's first: at one shard home's alone, as
    /// [`Self::follower_head`]; across shards, beside home's, each shard home's placement gives places, folded from its
    /// root and its own stream's frames in home's multiplexed log through the follower's prefix. Each shard's replay
    /// is kept and advanced with home's; one a trim restarted as home's opens from its root again.
    ///
    /// Beside each head, the last version of that shard's own stream the follower read through its prefix, a marker
    /// frame's included (`ShardWriter::mark_idle`), 0 for a stream it holds no frame of: by V5 the shard is complete
    /// through it, which the follower proves from the log alone.
    pub async fn follower_shard_heads(
        &mut self, owner: &Arc<()>,
    ) -> Result<Vec<(rtdb_format::log_record::shard::ShardId, HeadState, Version)>> {
        use rtdb_format::log_record::shard::ShardId;
        use rtdb_tx::replay::FoldScope;
        let state = self.follower_state(owner)?;
        let (end, home) = (state.head, state.transactions.head().clone());
        // Home's replay reads every frame of the multiplexed log, so it knows each stream's last version; a stream's
        // ordinal is its shard's number.
        let streamed: std::collections::BTreeMap<u32, Version> = state.streams.heads().collect();
        let streamed = |shard: ShardId| streamed.get(&shard.0).copied().unwrap_or(Version(0));
        let placement = home.meta.shard_placement().clone();
        let shards: Vec<ShardId> = placement.shards()
            .filter(|shard| *shard != ShardId::HOME && !placement.ranges_of(*shard).is_empty()).collect();
        let mut kept = std::mem::take(&mut self.seat.follower_shards);
        let mut heads = vec![(ShardId::HOME, self.erasure().masked(&home), streamed(ShardId::HOME))];
        let retention = self.options.adapter_receipt_retention;
        for shard in shards {
            let replayed = match kept.remove(&shard).filter(|previous| previous.head <= end) {
                Some(previous) => Committed::read_through(&self.db_log, &self.catalogs, retention, end, Some(previous)).await,
                None => Committed::open_shard(&self.db_log, &self.catalogs, retention, end, &home, shard).await,
            };
            let replayed = match replayed {
                Ok(replayed) if replayed.scope() == FoldScope::Shard(shard) => replayed,
                // A trim past the kept replay reopened it as home's: the shard opens from its root again.
                Ok(_) => Committed::open_shard(&self.db_log, &self.catalogs, retention, end, &home, shard).await
                    .map_err(follower_replay_failure)?,
                Err(error) => return Err(follower_replay_failure(error)),
            };
            heads.push((shard, self.erasure().masked(replayed.transactions.head()), streamed(shard)));
            self.seat.follower_shards.insert(shard, replayed);
        }
        Ok(heads)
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
        self.require_locally_clear()?;
        if !self.seat.assigned_follower.ptr_eq(&Arc::downgrade(owner)) || self.write_state.writer.is_some() {
            return Err(follower_unavailable());
        }
        self.seat.health.prefix().ok_or_else(follower_unavailable)
    }

    pub async fn follower_writer_head(&mut self, owner: &Arc<()>) -> Result<(Basis, u64)> {
        self.follower_state(owner)?;
        self.refresh().await?;
        let state = self.follower_state(owner)?;
        let cut = state.transactions.head().cut();
        Ok((cut.basis, state.stream.version(state.head)?.0))
    }

    /// Watches the log position this database has applied, and the log past it.
    pub fn watch_applied(&self) -> AppliedWatch {
        self.db_log.watch_applied(self.applied.subscribe())
    }

    /// Lets the placement schedule its writer visit on apply or flush pressure without a watch task.
    pub fn on_local_progress(&mut self, notify: impl Fn() + Send + Sync + 'static) {
        self.on_progress = Some(Box::new(notify));
    }

    /// The parent this database succeeds as a declared loss, from the marker its `ForkRoot` set in its fold: it serves
    /// only once the parent's checked `End` names it as its lost successor.
    pub fn lost_parent(&self) -> Option<Uuid> {
        self.seat.health.prefix()?.transactions.head().meta.succeeds_loss().map(Uuid::from_bytes)
    }

    fn install_committed(&mut self, state: Committed) {
        let head = state.head.0;
        let advanced = self.applied.send_if_modified(|applied| std::mem::replace(applied, head) != head);
        self.write_state.unpublished.set_live(state.transactions.head().live().live_batch_bytes());
        self.seat.health = seat::Health::Ready(state);
        self.publish_exact_mirror();
        if advanced && let Some(notify) = &self.on_progress {
            notify();
        }
    }

    /// The number this database's log is traced under: its database id.
    pub fn log_number(&self) -> u128 {
        self.db_log.number()
    }

    pub fn retained_floor(&self) -> Option<Lsn> {
        self.seat.health.prefix().map(|state| state.floor)
    }

    fn state(&self) -> &Committed {
        self.seat.health.prefix()
            .expect("operation requires a recovered prefix")
    }

    fn durable_transactions(&self) -> &TransactState {
        let replay = &self.state().transactions;
        self.write_state.writer
            .as_ref()
            .map(|writer| writer.pipeline.durable())
            .filter(|durable| durable.head().cut() == replay.head().cut())
            .unwrap_or(replay)
    }

    #[track_caller]
    fn authority(&self) -> Result<AppendAuthority> {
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

    async fn observe_reader_leases(&self) {
        if self.reader_leases.needs_witness() && let Ok(time) = self.keeper_time().await {
            self.reader_leases.observe(time);
        }
    }

    /// Keeper-witnessed time, asked after this call began: an after-T judgement needs `lower >= T`, a before-T one
    /// `upper < T`.
    async fn keeper_time(&self) -> Result<rtdb_log::SignedTime> {
        let seat = self.db_log.seat().ok_or_else(no_writer)?;
        let keepers = rtdb_log::KeeperWitness::new(&seat.log);
        rtdb_log::signed_time::fresh(&keepers).await
    }

    /// Reads this database's durable census read fence, if directory registers are attached.
    pub(super) async fn read_census_fence(&self) -> Result<Timestamp> {
        let Some(registers) = self.options.domain_storage.directory_registers() else {
            return Ok(Timestamp::MIN);
        };
        let Some(seat) = self.db_log.seat() else {
            return Ok(Timestamp::MIN);
        };
        let cell = rtdb_store::directory::Cell::new(seat.log.db.cell.as_str());
        let db = rtdb_store::directory::Db(self.options.database);
        Ok(registers.census_fences().read(&cell, db).await?.map_or(Timestamp::MIN, Timestamp))
    }

    /// Keeper-witnessed commit timestamp for the next batch, monotonic across census moments and the durable read fence.
    pub(super) async fn commit_time(&self) -> Result<Timestamp> {
        let witnessed = self.keeper_time().await?.upper;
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

fn terminal_outcome(record: &Record) -> Option<(u64, &'static str)> {
    match record {
        Record::Settle { tx } => Some((tx.0, "settled")),
        Record::Refuse { tx } => Some((tx.0, "refused")),
        _ => None,
    }
}

fn envelope(record: TransactionRecord) -> Result<Record> {
    Ok(match record {
        TransactionRecord::Tx(_) => Record::Tx {
            payload: record.encode()?.to_vec(),
            objects: Vec::new(),
        },
        TransactionRecord::Settle { tx } => Record::Settle { tx: Version(tx) },
        TransactionRecord::Refuse { tx } => Record::Refuse { tx: Version(tx) },
    })
}

fn follower_replay_failure(error: rtdb_tx::replay::ReplayError) -> Anomaly {
    match error {
        rtdb_tx::replay::ReplayError::Regressed(error) | rtdb_tx::replay::ReplayError::Failed { error, .. } => error,
    }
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


struct ForkBatchTimes;

#[async_trait::async_trait]
impl rtdb_fold_persisted::catalog::roots::ForkBatchTime for ForkBatchTimes {
    async fn batch_at(
        &self, head: &HeadState, storage: &Arc<rtdb_unit_store::cache::BufferPool>, time: Timestamp,
    ) -> Result<u64> {
        rtdb_fold_persisted::persisted::batch_at(head, storage, time).await
    }
}
