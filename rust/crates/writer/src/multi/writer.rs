mod ports;
mod row_deadlines;

use super::shard::{ShardReply, ShardRequest};

use rtdb_tx::transaction_api::{PHYSICAL_ERASURE, TIMED_TRANSACT, TRANSACT_REQUIRES};
use rtdb_log::no_writer;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::Arc,
};

use bytes::Bytes;
use sha2::{Digest, Sha256};
use logkeeper_contract::Lsn;
use rtdb_log::SegmentLogError;
use rtdb_store::register::{Cell, Db, RegisterStore};
use rtdb_value::coord::WriterEpoch;
use rtdb_unit_store::crypt::tokens::{TokenAuthority, VerifiedClaims};
use rtdb_format::{PublishRecord, log_record::{Record, shard::ShardRecord}};
use rtdb_tx::transact::{COUNT_RANGE_CONSTRAINT, Decision, Frame, GROUPED_COUNT_CONSTRAINT, LINEARIZABLE, RELATIVE_VALID_TIME, Receipt, ScopedTransact, Transact, Lookup, TransactState, TransactionRecord, TxKey, read_until};
use rtdb_fold_persisted::{PartitionValue, head::HeadState};
use rtdb_fold_persisted::derived::{ArtefactBuilder, ArtefactSource};
use rtdb_fold_persisted::catalog::{Admission, Decision as CatalogDecision, PublicationRequest, UnpublishedBudget};
use rtdb_fold_persisted::meta::{FoldMetaEffect};
use rtdb_history::lineage::fork_pins::PinnedRoot;
use rtdb_source_state::{HaltedReason, SourceBinding};
use rtdb_maintenance::{CapRewrite, available_artefact_jobs};
use rtdb_fold_persisted::persisted::{ReadKey, ReadSet, prefetch};
use rtdb_unit_store::cache::BufferPool;
use logkeeper_contract::Lsn as LogPosition;
use {
    rtdb_value::{labels::LabelScope, error::{Anomaly, AnomalyCategory, Result, WRITER_QUARANTINED}, id::TableRef, timestamp::Timestamp, coord::Version, coord::Cut as Basis},
    rtdb_budget::memory::MemoryReservation,
    rtdb_keys::claims::ClaimVerifier,
};
use tokio::{
    sync::{mpsc, oneshot, watch},
};

use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

use rtdb_log::frame_header::FrameCoordinates;
use crate::acknowledged::{self, Acknowledged};
use rtdb_log::segment_log::retained_charge;

use rtdb_tx::log_entry::RecordLog;
use rtdb_tx::request::{ErasureRequest, Request, RequestKind, SourceRetry, SourceStep, erasure_admission_bytes};
use crate::speculation::{SpeculationDecision, SpeculativeHead};

use super::flush::UploadedCut;
use super::ingest::BindSourceRequest;
use rtdb_tx::ingest::{IngestBatch, IngestPort, Ingested, SourceStart};
use super::{
    Entry, LogAppend, LogBudget, AppendAuthority, WriterCore, Parked, Role,
    SegmentLog, Speculation, Uuid, missing_receipt, next,
    sequencer::Sequencer,
};

const CAPACITY: usize = 64;
pub(super) const FEATURES: &[&str] = &[LINEARIZABLE, TIMED_TRANSACT, TRANSACT_REQUIRES, RELATIVE_VALID_TIME, PHYSICAL_ERASURE, COUNT_RANGE_CONSTRAINT, GROUPED_COUNT_CONSTRAINT, "row-visibility",
    rtdb_tx::transaction_api::RANKED_INDEX_DECLARATIONS];
pub(super) const SCOPED_FEATURES: &[&str] = &[LINEARIZABLE, TIMED_TRANSACT, TRANSACT_REQUIRES, PHYSICAL_ERASURE, "row-visibility"];
type Reply<T> = oneshot::Sender<Result<T>>;

enum Submission {
    Write(Work),
    ServingSubmit { request: Box<Transact>, epoch: u64, expiry: Timestamp, reply: Reply<Receipt> },
    Control(Box<ports::WriterControl>),
    AfterCut(Box<ports::AfterCutControl>),
    #[cfg(test)]
    Inspect(Box<dyn FnOnce(&WriterCore) + Send>),
    Shutdown(Reply<()>),
    FenceForMove(Reply<Lsn>),
    Flush(Reply<Option<LogPosition>>),
    Park(Reply<Parked>),
    AdapterSubmit {
        epoch: u64,
        principal: [u8; 32],
        submit: Box<rtdb_tx::adapter_request::Submit>,
        seal: rtdb_tx::adapter_request::SubmitSeal,
        grant: Option<rtdb_tx::adapter_request::SubmitGrant>,
        reply: Reply<(Receipt, Option<rtdb_log::writer_seal::WriterSeal>)>,
    },
    BindSource {
        retry_key: Vec<u8>,
        request: Box<BindSourceRequest>,
        reply: Reply<Receipt>,
    },
    UnbindSource { retry_key: Vec<u8>, reply: Reply<Receipt> },
    RestartSource { bound_at: u64, reply: Reply<SourceStart> },
    HaltSource { bound_at: u64, reason: HaltedReason, reply: Reply<()> },
    LeaseReleased { generation: u64, reply: Reply<()> },
    Ingest(Box<IngestBatch>, Reply<Ingested>),
    Erasure(Box<ErasureRequest>, Reply<Receipt>),
    Publication(Box<PublicationRequest>, Reply<CatalogDecision>),
}

/// Bypasses the ordered queue so withdrawal runs before the next group is admitted.
enum Control {
    Shutdown(Reply<()>),
    FenceForMove(Reply<Lsn>),
}

struct Scope {
    labels: LabelScope,
    namespace: [u8; 32],
}

impl Scope {
    fn authority(&self) -> ScopedTransact<'_> {
        ScopedTransact {
            labels: &self.labels,
            receipt_namespace: self.namespace,
        }
    }
}

#[derive(Clone, Copy)]
enum TransactionOrder<'a> {
    Local,
    Scoped(ScopedTransact<'a>),
    /// A grant's transaction: its scope names `epoch`, it expires at `expiry`, and `erases` is whether the grant
    /// carries erase rights, which a suspended database requires of a granted erasure (`granted_kind`).
    Granted { epoch: u64, expiry: Timestamp, erases: bool },
}

impl<'a> TransactionOrder<'a> {
    fn scope(self) -> Option<ScopedTransact<'a>> {
        match self {
            Self::Scoped(scope) => Some(scope),
            Self::Local | Self::Granted { .. } => None,
        }
    }
}

impl WriterCore {
    /// Applies a transaction inside an operation that already owns this database.
    #[cfg(test)]
    pub(crate) async fn apply_transaction(&mut self, request: &Transact) -> Result<Receipt> {
        self.apply_serial_transaction(request, TransactionOrder::Local).await
    }

    async fn apply_serial_transaction(&mut self, request: &Transact, order: TransactionOrder<'_>) -> Result<Receipt> {
        let mut attempts = 0usize;
        let receipt = loop {
            match Box::pin(self.resolve_serial_transaction(request, order)).await {
                Ok(receipt) => break receipt,
                Err(error) => {
                    Box::pin(self.writes().recover_after_failure()).await;
                    if error.code == super::CENSUS_FENCE_ADVANCED && attempts < 3 {
                        attempts += 1;
                        continue;
                    }
                    return Err(error);
                }
            }
        };
        if matches!(order, TransactionOrder::Granted { .. }) {
            return Ok(receipt);
        }

        self.write_view().project_receipt(receipt, order.scope()).await
    }

    /// A granted transaction's scope: the grant's writer epoch, and, unless the transaction is a granted erasure
    /// ([`granted_kind`]), an unsuspended database. A suspension never blocks the right to erasure.
    pub(super) async fn require_granted_scope(&self, request: &Transact, epoch: u64, erases: bool) -> Result<()> {
        self.require_scope_admitting(epoch, None, granted_kind(request, erases)).await
    }

    async fn require_transaction_order(&self, request: &Transact, order: TransactionOrder<'_>) -> Result<()> {
        if let TransactionOrder::Granted { epoch, expiry, erases } = order {
            self.require_granted_scope(request, epoch, erases).await?;
            if Timestamp(self.options.wall.now().as_micros()) >= expiry {
                return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.auth/workload-grant",
                    "The workload grant expired before the writer decision"));
            }
        }
        Ok(())
    }

    async fn resolve_serial_transaction(
        &mut self,
        request: &Transact,
        order: TransactionOrder<'_>,
    ) -> Result<Receipt> {
        if request.validates_only() {
            self.refresh().await?;
        } else {
            self.refresh_for_write().await?;
        }
        self.require_transaction_order(request, order).await?;
        let scope = order.scope();
        let claims = self
            .custody
            .tokens()
            .verify_claims_in(request.claims(), scope.map(|scope| scope.labels))
            .await;
        let planned = match self.writes().decide_one(request, scope, &claims).await {
            Err(error) if error.code == rtdb_fold_persisted::history::UNIT_UNREADABLE => {
                self.erasure_work().follow_successors().await?;
                // A key an ancestor's erase or revocation removed while this writer's read of its mark was leased.
                self.erasure_work().refresh_ledgers_now().await?;
                self.writes().decide_one(request, scope, &claims).await?
            }
            planned => planned?,
        };
        if let Err(error) = self.require_transaction_order(request, order).await {
            return Err(match planned {
                Planned::Answer(_) => error,
                Planned::Append(_) => self.writes().begin_write_recovery(AttemptError::BeforeAppend(error)),
            });
        }
        let write = match planned {
            Planned::Answer(receipt) => {
                if receipt.erasure.is_some() {
                    self.erasure_work().finish_owed_erasure().await?;
                }
                return Ok(receipt);
            }
            Planned::Append(write) => write,
        };
        let writer_epoch = self.authority()?;
        let original = write.at;
        let (_, receipts) = self.writes().commit_one(writer_epoch, write).await?;
        let receipt = receipt_for(receipts, self.state().stream.version(original)?.0, &request.key)?;
        if request.uses_erasure() {
            self.erasure().write_owed_ledger_entry(receipt.basis.position()).await?;
            // A cut older than the erase hides its rows only through the ledger, so its reads take the entry before
            // the erase is acknowledged.
            self.erasure_work().refresh_ledgers().await?;
            self.publish_exact_mirror();
            self.erasure().report_due().await;
        }
        Ok(receipt)
    }
}

struct Work {
    request: Transact,
    scope: Option<Scope>,
    claims: VerifiedClaims,
    reply: Reply<Receipt>,
}

impl Work {
    fn key(&self) -> TxKey {
        TxKey {
            namespace: self.request.receipt_namespace(self.scope.as_ref().map(|scope| scope.namespace)),
            key: self.request.key.clone(),
        }
    }

    fn batchable(&self) -> bool {
        !self.request.uses_erasure() && !self.request.validates_only()
    }
}

pub struct WriterHandle {
    input: mpsc::Sender<Submission>,
    control: mpsc::Sender<Control>,
    _task: AbortOnDropHandle<()>,
    database_id: [u8; 16],
    monotonic: Arc<dyn rtdb_effects::Monotonic>,
    wall: Arc<dyn rtdb_effects::WallClock>,
    tokens: TokenAuthority,
    write_features: &'static [&'static str],
    buffers: Arc<rtdb_unit_store::cache::BufferPool>,
    exact_mirror: Arc<std::sync::RwLock<Option<rtdb_fold_persisted::exact_mirror::VerifiedExactState>>>,
    on_progress: Arc<std::sync::Mutex<Option<Arc<dyn Fn() + Send + Sync>>>>,
    fresh: Arc<std::sync::Mutex<Option<rtdb_log::FreshProbe>>>,
    status: watch::Receiver<WriterStatus>,
    applied: rtdb_log::AppliedWatch,
    /// Whether the database is configured with more than one shard (`MultiOptions::shards`): only then does a read ask
    /// the pipeline for its shard runtime's read side.
    sharded: Arc<std::sync::atomic::AtomicBool>,
}

#[derive(Clone)]
pub struct WriterStatus {
    pub role: Role,
    pub failure: Option<Anomaly>,
    pub retained_log_bytes: u64,
    pub unflushed_bytes: u64,
    pub needs_reseal: bool,
    pub roll_due: Option<tokio::time::Instant>,
    pub handed_off: bool,
}

impl WriterStatus {
    fn of(database: &WriterCore) -> Self {
        let seat = database.seat_status();
        Self {
            role: database.role(),
            failure: database.require_locally_clear().err(),
            retained_log_bytes: database.retained_log_bytes().unwrap_or_default(),
            unflushed_bytes: database.write_view().unflushed_bytes(),
            needs_reseal: seat.needs_reseal(),
            roll_due: seat.roll_due(),
            handed_off: seat.handed_off(),
        }
    }
}

struct Observations {
    status: watch::Sender<WriterStatus>,
    fresh: Arc<std::sync::Mutex<Option<rtdb_log::FreshProbe>>>,
}

impl Observations {
    fn publish(&self, database: &WriterCore) {
        *self.fresh.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = database.seat_status().fresh_probe();
        self.status.send_replace(WriterStatus::of(database));
    }
}

impl WriterHandle {
    pub fn database_id(&self) -> [u8; 16] { self.database_id }
    pub fn monotonic(&self) -> Arc<dyn rtdb_effects::Monotonic> { Arc::clone(&self.monotonic) }
    pub fn wall(&self) -> Arc<dyn rtdb_effects::WallClock> { Arc::clone(&self.wall) }
    pub fn token_authority(&self) -> TokenAuthority { self.tokens.clone() }
    pub fn write_features(&self) -> &'static [&'static str] { self.write_features }
    pub fn buffers(&self) -> Arc<rtdb_unit_store::cache::BufferPool> { Arc::clone(&self.buffers) }

    /// A lock-free mirror of the committed head, for reads that need not confirm the writer's epoch.
    pub fn exact_mirror(&self) -> rtdb_fold_persisted::exact_mirror::ExactQuorumMirror {
        let fresh = self.fresh.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone();
        rtdb_fold_persisted::exact_mirror::ExactQuorumMirror::new(fresh, Arc::clone(&self.exact_mirror))
    }

    /// Lets the placement schedule its writer visit on apply or flush pressure without a watch task.
    pub fn on_local_progress(&self, notify: impl Fn() + Send + Sync + 'static) {
        *self.on_progress.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Arc::new(notify));
    }

    pub fn status(&self) -> WriterStatus { self.status.borrow().clone() }

    pub fn watch_applied(&self) -> rtdb_log::AppliedWatch {
        let mut applied = self.applied.clone();
        applied.mark_seen();
        applied
    }

    pub async fn job_root(&self) -> Option<rtdb_maintenance::jobs::JobRoot> {
        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::JobRoot(reply)))).await.ok().flatten()
    }

    /// Runs a flush cut between ordered writes if policy calls for one, and reports the position of its `RootPublish`.
    pub async fn flush(&self) -> Result<Option<LogPosition>> {
        self.request(Submission::Flush).await
    }

    /// Parks the database between ordered writes.
    pub async fn park(&self) -> Result<Parked> {
        self.request(Submission::Park).await
    }

    /// Resolves an adapter submission on the writer even if the caller drops the reply.
    /// An applied submit ends its own batch and keeps its original seal before replying.
    /// An Exact request returns the kept seal.
    pub async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_tx::adapter_request::Submit, seal: rtdb_tx::adapter_request::SubmitSeal, grant: Option<rtdb_tx::adapter_request::SubmitGrant>,
    ) -> Result<(Receipt, Option<rtdb_log::writer_seal::WriterSeal>)> {
        self.request(|reply| Submission::AdapterSubmit { epoch, principal, submit: Box::new(submit), seal, grant, reply }).await
    }

    /// Binds the database's external source between ordered writes.
    pub async fn bind_source(
        &self, retry_key: Vec<u8>, request: BindSourceRequest,
    ) -> Result<Receipt> {
        self.request(|reply| Submission::BindSource { retry_key, request: Box::new(request), reply }).await
    }

    /// Stops the database's external source between ordered writes.
    pub async fn unbind_source(&self, retry_key: Vec<u8>) -> Result<Receipt> {
        self.request(|reply| Submission::UnbindSource { retry_key, reply }).await
    }

    pub(crate) fn new(database: WriterCore) -> Self {
        let database_id = database.database_id();
        let monotonic = database.monotonic();
        let wall = database.wall();
        let tokens = database.token_authority();
        let write_features = database.write_view().write_features();
        let buffers = database.buffers();
        let exact_mirror = Arc::clone(&database.exact_mirror);
        let on_progress = Arc::clone(&database.on_progress);
        let fresh = Arc::new(std::sync::Mutex::new(database.seat_status().fresh_probe()));
        let applied = database.watch_applied();
        let sharded = Arc::new(std::sync::atomic::AtomicBool::new(database.options.shards.get() > 1));
        let (input, receive) = mpsc::channel(CAPACITY);
        let (control, controls) = mpsc::channel(1);
        let (observations, status) = watch::channel(WriterStatus::of(&database));
        let writer = Writer {
            database,
            status: Observations { status: observations, fresh: Arc::clone(&fresh) },
            input: receive,
            controls,
        };
        let task = tokio::spawn(writer.run());
        Self {
            input,
            control,
            _task: AbortOnDropHandle::new(task),
            database_id,
            monotonic,
            wall,
            tokens,
            write_features,
            buffers,
            exact_mirror,
            on_progress,
            fresh,
            status,
            applied,
            sharded,
        }
    }

    /// The read side of the database's shard runtime (SHARD-v1 §4), taken between two of its requests: `None` for a
    /// database of one shard, without a hop through the pipeline, and while no runtime runs.
    pub async fn shard_reads(&self) -> Result<Option<super::shard::ShardReads>> {
        if !self.sharded.load(std::sync::atomic::Ordering::Acquire) {
            return Ok(None);
        }
        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::ShardReads(reply)))).await
    }

    pub async fn transact(&self, request: Transact) -> Result<Receipt> {
        self.submit(request, None).await
    }

    pub async fn transact_at_epoch(&self, request: Transact, epoch: u64, expiry: Timestamp) -> Result<Receipt> {
        self.request(|reply| Submission::ServingSubmit { request: Box::new(request), epoch, expiry, reply }).await
    }

    pub async fn transact_scoped(
        &self,
        request: Transact,
        labels: LabelScope,
        receipt_namespace: [u8; 32],
    ) -> Result<Receipt> {
        self.submit(
            request,
            Some(Scope {
                labels,
                namespace: receipt_namespace,
            }),
        )
        .await
    }

    async fn submit(&self, request: Transact, scope: Option<Scope>) -> Result<Receipt> {
        let claims = self.tokens
            .verify_claims_in(request.claims(), scope.as_ref().map(|scope| &scope.labels))
            .await;
        let (reply, result) = oneshot::channel();
        self.input
            .send(Submission::Write(Work {
                request,
                scope,
                claims,
                reply,
            }))
            .await
            .map_err(|_| pipeline_closed())?;
        result.await.map_err(|_| pipeline_closed())?
    }

    /// Admits a linearizable read under the seal: its fresh round is shared with every concurrent read and runs
    /// outside the submission queue; the cut it returns is then confirmed between commit groups, and the read returns
    /// only once the database covers every commit (`SeatLifecycle::confirm_cut`). Answers the cut the round answered
    /// at, which the read is at or above ([`rtdb_log::FreshCut::position`]).
    pub async fn confirm_read(&self) -> Result<rtdb_log::FreshCut> {
        let cut = self.fresh_cut().await?;
        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::ConfirmRead { cut, reply }))).await?;
        Ok(cut)
    }

    /// The cut of a fresh round sent after this call (`FreshProbe::cut`).
    async fn fresh_cut(&self) -> Result<rtdb_log::FreshCut> {
        let probe = self.fresh.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone();
        probe.ok_or_else(super::fresh::unprobed)?.cut().await
    }

    /// The applied head, under the same settled append boundary that the log confirms.
    pub async fn confirmed_head(&self) -> Result<HeadState> {
        Ok(self.planned_head().await?.0)
    }

    /// The confirmed head, and a publisher of what is built over it, planned against the chain's ledgers as the head's
    /// masks hold them.
    pub async fn planned_head(&self) -> Result<(HeadState, PlannedPublisher<'_>)> {
        let cut = self.fresh_cut().await?;
        let (head, mark) = self
            .request(|reply| Submission::Control(Box::new(ports::WriterControl::PlannedHead { cut, reply })))
            .await?;
        Ok((head, self.planned(mark)))
    }

    /// Builds every derived file `builders` lack over the writer's confirmed head and publishes each through its write
    /// pipeline, ordered between writes like a flush cut, planned against the erase ledgers the head reads under.
    /// A publication the catalog does not apply, as when compaction superseded the trie meanwhile, leaves an orphan for
    /// collection rather than failing the pass.
    pub async fn build_derived(&self, builders: &[Arc<dyn ArtefactBuilder<PartitionValue>>], cancellation: &CancellationToken) -> Result<()> {
        if builders.is_empty() { return Ok(()); }
        let (head, publisher) = self.planned_head().await?;
        let tables = head.catalog.tables().cloned().collect::<Vec<TableRef>>();
        let head = head.make_resident(&tables).await?;
        let base = head.catalog.at();
        let value = Arc::new(PartitionValue::at_head(&head, None, Default::default()));
        for builder in builders {
            let definitions = builder.retained_definitions(&builder.definitions(&value, cancellation).await?);
            for job in available_artefact_jobs(value.trie_catalog(), &definitions) {
                builder.build_derived(&job, ArtefactSource::Stored, &value, base, &publisher, cancellation).await?;
            }
        }
        Ok(())
    }

    /// Settles and withdraws the writer between append groups; the caller then ends the writer epoch.
    pub async fn shutdown(&self) -> Result<()> {
        self.control(Control::Shutdown).await
    }

    pub async fn fence_for_move(&self) -> Result<Lsn> {
        self.control(Control::FenceForMove).await
    }

    async fn control<T>(&self, control: impl FnOnce(Reply<T>) -> Control) -> Result<T> {
        let (reply, result) = oneshot::channel();
        self.control.send(control(reply)).await.map_err(|_| pipeline_closed())?;
        result.await.map_err(|_| pipeline_closed())?
    }

    #[cfg(test)]
    pub(super) async fn inspect<T: Send + 'static>(
        &self, inspect: impl FnOnce(&WriterCore) -> T + Send + 'static,
    ) -> T {
        let (reply, result) = oneshot::channel();
        self.input
            .send(Submission::Inspect(Box::new(move |database| {
                let _ = reply.send(inspect(database));
            })))
            .await
            .map_err(|_| pipeline_closed())
            .unwrap();
        result.await.unwrap()
    }

    async fn request<T>(&self, submission: impl FnOnce(Reply<T>) -> Submission) -> Result<T> {
        let (reply, result) = oneshot::channel();
        self.input.send(submission(reply)).await.map_err(|_| pipeline_closed())?;
        result.await.map_err(|_| pipeline_closed())?
    }
}

#[async_trait::async_trait]
impl IngestPort for WriterHandle {
    async fn ingest(&self, batch: IngestBatch) -> Result<Ingested> {
        self.request(|reply| Submission::Ingest(Box::new(batch), reply)).await
    }

    async fn restart(&self, bound_at: u64) -> Result<SourceStart> {
        self.request(|reply| Submission::RestartSource { bound_at, reply }).await
    }

    async fn halt(&self, bound_at: u64, reason: HaltedReason) -> Result<()> {
        self.request(|reply| Submission::HaltSource { bound_at, reason, reply }).await
    }

    async fn lease_released(&self, generation: u64) -> Result<()> {
        self.request(|reply| Submission::LeaseReleased { generation, reply }).await
    }
}

impl WriterHandle {
    /// Publishes a job's output, planned against the chain's ledgers as `planned` records them, ordered between writes
    /// like a flush cut. Every derived publication of a Multi writer comes this way.
    pub async fn publish_job(&self, record: PublishRecord, planned: rtdb_fold_core::erasure::LedgerMark) -> Result<CatalogDecision> {
        self.request(|reply| Submission::Publication(Box::new(PublicationRequest::new(record, planned)), reply)).await
    }

    /// A publisher of what a builder makes over files it read under `planned`.
    pub fn planned(&self, planned: rtdb_fold_core::erasure::LedgerMark) -> PlannedPublisher<'_> {
        PlannedPublisher { pipeline: self, planned }
    }
}

/// Passive: a builder's derived publications through a writer's pipeline, each planned against the erase ledgers as
/// `planned` records them, so the writer refuses one an erase overtook while it was built.
pub struct PlannedPublisher<'a> {
    pipeline: &'a WriterHandle,
    planned: rtdb_fold_core::erasure::LedgerMark,
}

#[async_trait::async_trait]
impl rtdb_fold_persisted::derived::DerivedPublisher for PlannedPublisher<'_> {
    async fn publish_derived(&self, record: PublishRecord) -> Result<CatalogDecision> {
        self.pipeline.publish_job(record, self.planned.clone()).await
    }
}

struct Staged {
    work: Work,
    write: Append,
}

pub(super) struct Append {
    genesis: Option<rtdb_tx::log_entry::GenesisAppend>,
    /// The version the grant gave the frame, which its entry carries to the append (SHARD-v1 A17).
    pub(super) version: Version,
    /// The log position the frame is appended at: today the stream's position of `version`, checked again at append.
    pub(super) at: Lsn,
    pub(super) entry: Entry<Record>,
    pub(super) admit_before: Option<Timestamp>,
    /// The unpublished bytes this batch reserved at admission, released once it applies.
    pub(super) _admission: Option<Admission>,
}

pub(super) struct Authority {
    db_log: SegmentLog,
    row_deadline_store: Option<RegisterStore>,
    census_fence_reader: Option<Arc<dyn crate::CensusFenceReader>>,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
    due_reporter: Option<Arc<dyn crate::due::DueReporter>>,
    pub(super) writer_epoch: AppendAuthority,
    next: Lsn,
    /// The writer's stream map, which places each frame it appends on the version line.
    stream: FrameCoordinates,
    budget: LogBudget,
}

pub(super) struct Appended {
    /// The `hi` the keepers witnessed at this append: a before-T write's verdict. `MAX` where nothing witnessed it,
    /// which refuses every before-T write.
    upper: Timestamp,
    accepted: Acknowledged<Append>,
    frame_digests: Vec<[u8; 32]>,
    restore_opening: Option<rtdb_log::frame_header::RestoredRecordOpening>,
}

impl Authority {
    /// The newest keeper-witnessed lower bound on now: a before-T write is known late once it reaches T, with no clock
    /// of this node's read. `MIN` before anything was witnessed, which refuses nothing early.
    pub(super) fn witnessed_lower(&self) -> Timestamp {
        self.db_log.seat().and_then(|seat| seat.witnessed.latest()).map_or(Timestamp::MIN, |witness| Timestamp(witness.lo))
    }

    /// Returns the clock bound after the append and the digest of the last
    /// record's bytes.
    pub(super) async fn append(
        &self,
        writes: Vec<Append>,
        reserve: u64,
    ) -> std::result::Result<Appended, AttemptError> {
        let expected = writes.last().ok_or_else(|| AttemptError::Local(order_error("The append group is empty")))?.at;
        let mut records = Vec::with_capacity(writes.len());
        let mut frame_digests = Vec::with_capacity(writes.len());
        let mut restore_opening = None;
        let mut tail = [0; 32];
        let mut writes = writes;
        let singleton = writes.len() == 1;
        for (offset, write) in writes.iter_mut().enumerate() {
            if !acknowledged::admits_entry(self.next.0, offset, write.at.0, self.writer_epoch.epoch.0, write.entry.epoch.0) {
                return Err(AttemptError::Local(order_error(
                    "The append group must follow the acknowledged prefix under the active writer epoch",
                )));
            }
            if !places_version(self.stream, write) {
                return Err(AttemptError::Local(order_error("A frame's append position does not hold the version its grant gave it")));
            }
            let frame = if let Some(genesis) = &write.genesis {
                if !singleton {
                    return Err(AttemptError::Local(order_error("Genesis occupies a singleton batch")));
                }
                self.db_log.encode_genesis(write.at, self.stream, &mut write.entry, genesis).await
            } else {
                self.db_log.encode(write.at, self.stream, &mut write.entry).await
            }.map_err(AttemptError::Local)?;
            if let Some(opening) = frame.restore_opening {
                restore_opening = Some(opening);
            }
            frame_digests.push(frame.digest);
            tail = Sha256::digest(&frame.accepted).into();
            records.push((write.at, frame.record));
        }
        let lower = self.witnessed_lower();
        let cutoff = writes.iter().filter_map(|write| write.admit_before).min();
        if cutoff.is_some_and(|cutoff| lower >= cutoff) {
            return Err(AttemptError::Local(workload_denied()));
        }
        let charges: Vec<_> = records.iter().map(|(_, record)| retained_charge(record.bytes.len())).collect();
        let append = if writes.iter().any(|write| {
            write.entry.sections.section(<rtdb_fold_persisted::sections::TxBatch as rtdb_format::schema::Schema>::NAME).is_some()
        }) {
            LogAppend::Transaction
        } else {
            let sections = &writes[0].entry.sections;
            if sections.section(<rtdb_fold_persisted::sections::CatalogPublish as rtdb_format::schema::Schema>::NAME).is_some()
                || sections.section(<rtdb_fold_persisted::sections::RootPublish as rtdb_format::schema::Schema>::NAME).is_some()
                || sections.section(<rtdb_fold_persisted::sections::Removed as rtdb_format::schema::Schema>::NAME).is_some()
                || sections.section(<rtdb_fold_persisted::sections::FlushCut as rtdb_format::schema::Schema>::NAME).is_some()
                || sections.section(<rtdb_fold_persisted::sections::SketchesDropped as rtdb_format::schema::Schema>::NAME).is_some()
            {
                LogAppend::Flush
            } else if sections.section(<rtdb_history::lineage::ForkReleased as rtdb_format::schema::Schema>::NAME).is_some()
                || sections.section(<rtdb_fold_persisted::sections::HistoryPinReleased as rtdb_format::schema::Schema>::NAME).is_some()
                || sections.section(<rtdb_fold_persisted::sections::LineageMask as rtdb_format::schema::Schema>::NAME).is_some()
            {
                LogAppend::Settlement
            } else {
                LogAppend::Control
            }
        };
        let bytes = charges.iter().sum::<u64>().saturating_add(reserve);
        self.budget.admit(bytes, append).map_err(AttemptError::Local)?;
        if let Some(seat) = self.db_log.seat() {
            let cell = Cell::new(seat.log.db.cell.as_str());
            let db = Db(self.db_log.database);
            if let Some(reader) = &self.census_fence_reader
                && let Some(fence) = reader.read(&cell, db).await.map_err(AttemptError::BeforeAppend)?
            {
                let fence = Timestamp(fence);
                if writes.iter().any(|write| record_min_commit_ts(&write.entry).is_some_and(|ts| ts < fence)) {
                    return Err(AttemptError::BeforeAppend(census_fence_advanced()));
                }
            }
        }
        let row_deadlines = self.reserve_row_deadlines(&writes, &records).await?;
        let (head, witnessed) = self.db_log.append_witnessed(records).await.map_err(AttemptError::SegmentLog)?;
        let upper = witnessed.map_or(Timestamp::MAX, |witness| Timestamp(witness.hi));
        if let Some(log) = row_deadlines {
            row_deadlines::settle(&log).await.map_err(AttemptError::Local)?;
        }
        let cut = acknowledged::Cut { log_number: self.db_log.number(), epoch: self.writer_epoch.epoch.0, through: expected.0 };
        let accepted = acknowledged::bind(cut, head.0, writes, charges, tail)
            .ok_or_else(|| AttemptError::Local(order_error("The log acknowledged a different group head")))?;
        Ok(Appended { upper, accepted, frame_digests, restore_opening })
    }
}

pub(super) const CENSUS_FENCE_ADVANCED: &str = "rtdb.census/read-fence";

fn census_fence_advanced() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, CENSUS_FENCE_ADVANCED, "The census read fence advanced past the batch's commit time; retry")
}

pub(super) fn record_min_commit_ts(entry: &Entry<Record>) -> Option<Timestamp> {
    if let Some(batch) = entry.sections.decode_section::<rtdb_fold_persisted::sections::TxBatch>().ok().flatten() {
        let TransactionRecord::Tx(tx) = TransactionRecord::decode(&batch.payload).ok()?;
        return Some(tx.commit_ts());
    }
    match &entry.record {
        Record::Shard(rtdb_format::log_record::shard::ShardRecord::Apply { share, .. }) => {
            let TransactionRecord::Tx(tx) = rtdb_tx::log_entry::share_transaction(share).ok()?;
            Some(tx.commit_ts())
        }
        Record::Shard(rtdb_format::log_record::shard::ShardRecord::Settle { shares, .. }) => {
            shares.iter().filter_map(|share| {
                let TransactionRecord::Tx(tx) = rtdb_tx::log_entry::share_transaction(&share.payload).ok()?;
                Some(tx.commit_ts())
            }).min()
        }
        _ => None,
    }
}

pub(super) enum AttemptError {
    BeforeAppend(Anomaly),
    Local(Anomaly),
    SegmentLog(SegmentLogError),
}

struct Writer {
    database: WriterCore,
    status: Observations,
    input: mpsc::Receiver<Submission>,
    controls: mpsc::Receiver<Control>,
}

impl Writer {
    async fn run(self) {
        let Self { mut database, status, mut input, mut controls } = self;
        let mut barrier = None;
        let mut pending = None;
        // The flush cut whose files are uploading while groups go on committing, and the derived publications it holds back.
        let mut upload: Option<AbortOnDropHandle<Result<UploadedCut>>> = None;
        let mut waiting = Waiting::default();
        #[cfg(test)]
        {
            waiting.held = Arc::clone(&database.write_state.waiting_held);
        }
        loop {
            // A database of shards starts every writer an operation left at rest again, over the queues it kept, and lets a
            // lane ask a flush; at N = 1 no runtime is running.
            let trim_due = database.sharded.as_deref_mut().map(|sharded| {
                sharded.resume();
                sharded.trim_due()
            });
            let submission = if let Some(control) = pending.take() {
                match control {
                    Control::Shutdown(reply) => Submission::Shutdown(reply),
                    Control::FenceForMove(reply) => Submission::FenceForMove(reply),
                }
            } else if let Some(submission) = barrier.take() {
                submission
            } else {
                tokio::select! {
                    submission = input.recv() => match submission {
                        Some(submission) => submission,
                        None => return,
                    },
                    control = controls.recv() => {
                        if control.is_none() { return; }
                        pending = control;
                        continue;
                    }
                    uploaded = async { upload.as_mut().expect("guarded by the branch condition").await }, if upload.is_some() => {
                        upload = None;
                        Box::pin(finish_cut(&mut database, &status, uploaded, &mut waiting)).await;
                        continue;
                    }
                    () = async { trim_due.as_ref().expect("guarded by the branch condition").notified().await }, if trim_due.is_some() => {
                        if let Err(error) = Box::pin(database.shard_enforce_trim()).await {
                            tracing::warn!(code = %error.code, "A shard's flush the trim gate asked did not finish; the next batch asks it again");
                        }
                        status.publish(&database);
                        continue;
                    }
                }
            };
            match &submission {
                Submission::Shutdown(_) | Submission::FenceForMove(_) => {
                    // The `FlushCut` stays in the log, and the next writer resumes the cut.
                    if let Some(handle) = upload.take() {
                        handle.abort();
                    }
                    for (_, _, reply) in waiting.drain() {
                        let _ = reply.send(Err(no_writer()));
                    }
                }
                Submission::Flush(_) | Submission::Park(_) | Submission::AfterCut(_) => {
                    if let Some(handle) = upload.take() {
                        Box::pin(finish_cut(&mut database, &status, handle.await, &mut waiting)).await;
                    }
                }
                _ => {}
            }
            // A database of more than one shard routes its writes to the queues of the shard writers, each running as its
            // own task and answering for itself, and flushes and parks through them (SHARD-v1 §3, §8); at N = 1 no runtime
            // is running and every submission takes today's path.
            let submission = if database.sharded.is_some() {
                match submission {
                    Submission::Write(work) if work.scope.is_some() => {
                        let _ = work.reply.send(Err(Anomaly::unsupported(super::shard::SHARD_UNSUPPORTED,
                            "A database of shards runs no scoped transaction in stage 1")));
                        continue;
                    }
                    Submission::Write(work) => {
                        database.shard_dispatch(ShardRequest::Plain(work.request), ShardReply::Receipt(work.reply));
                        continue;
                    }
                    Submission::ServingSubmit { request, epoch, expiry, reply } => {
                        match database.shard_granted(epoch, expiry, granted_kind(&request, false)).await {
                            Ok(()) => database.shard_dispatch(ShardRequest::Granted { transact: *request, expiry }, ShardReply::Receipt(reply)),
                            Err(error) => drop(reply.send(Err(error))),
                        }
                        continue;
                    }
                    Submission::AdapterSubmit { epoch, principal, submit, seal, grant, reply } => {
                        let request = match database.shard_adapter(epoch, Transact::adapter(principal, *submit), grant).await {
                            Ok(request) => request,
                            Err(error) => {
                                let _ = reply.send(Err(error));
                                continue;
                            }
                        };
                        let (receipt, answer) = oneshot::channel();
                        database.shard_dispatch(request, ShardReply::Receipt(receipt));
                        let answer = async move { answer.await.unwrap_or_else(|_| Err(pipeline_closed())) };
                        match seal {
                            rtdb_tx::adapter_request::SubmitSeal::ReceiptOnly => {
                                drop(tokio::spawn(async move { drop(reply.send(answer.await.map(|receipt| (receipt, None)))) }));
                            }
                            rtdb_tx::adapter_request::SubmitSeal::Exact => {
                                let result = match answer.await {
                                    Ok(receipt) => match database.applied_through(receipt.basis.position()).await {
                                        Ok(()) => database.write_view().adapter_exact_seal(&receipt).await.map(|seal| (receipt, seal)),
                                        Err(error) => Err(error),
                                    },
                                    Err(error) => Err(error),
                                };
                                let _ = reply.send(result);
                            }
                        }
                        continue;
                    }
                    Submission::Flush(reply) => {
                        let result = Box::pin(database.shard_flush()).await;
                        status.publish(&database);
                        let _ = reply.send(result);
                        continue;
                    }
                    Submission::Park(reply) => {
                        let result = Box::pin(database.park_shards()).await;
                        status.publish(&database);
                        let _ = reply.send(result);
                        continue;
                    }
                    submission => submission,
                }
            } else {
                submission
            };
            match submission {
                Submission::Write(work) if work.batchable() => {
                    Box::pin(burst(&mut database, &status, &mut input, &mut barrier, &mut controls, &mut pending, work)).await;
                    if upload.is_none() {
                        upload = start_cut(&mut database).await;
                        status.publish(&database);
                    }
                    status.publish(&database);
                }
                Submission::Write(work) => {
                    let order = work.scope.as_ref().map_or(TransactionOrder::Local, |scope| TransactionOrder::Scoped(scope.authority()));
                    let result = Box::pin(database.apply_serial_transaction(&work.request, order)).await;
                    status.publish(&database);
                    let _ = work.reply.send(result);
                }
                Submission::ServingSubmit { request, epoch, expiry, reply } => {
                    // A serving grant carries no erase rights: it is admitted as a write.
                    let order = TransactionOrder::Granted { epoch, expiry, erases: false };
                    let result = Box::pin(database.apply_serial_transaction(&request, order)).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::Shutdown(reply) => {
                    let result = Box::pin(async { database.writes().shutdown_writer().await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::FenceForMove(reply) => {
                    let result = Box::pin(database.seat_lifecycle().fence_for_move()).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::Control(control) => Box::pin(control.execute(&mut database, &status)).await,
                Submission::AfterCut(control) => Box::pin(control.execute(&mut database, &status)).await,
                #[cfg(test)]
                Submission::Inspect(inspect) => inspect(&database),
                Submission::Flush(reply) => {
                    let result = Box::pin(async { database.flush_writer().flush().await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::Park(reply) => {
                    let result = Box::pin(async { database.flush_writer().park().await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::AdapterSubmit { epoch, principal, submit, seal, grant, reply } => {
                    let result = Box::pin(async {
                        let receipt = match grant {
                            Some(grant) => database.apply_serial_transaction(
                                &Transact::adapter(principal, *submit),
                                TransactionOrder::Granted { epoch, expiry: grant.expiry, erases: grant.erases },
                            ).await?,
                            None => database.writes().adapter_submit(epoch, principal, *submit).await?,
                        };
                        let seal = match seal {
                            rtdb_tx::adapter_request::SubmitSeal::ReceiptOnly => None,
                            rtdb_tx::adapter_request::SubmitSeal::Exact => database.write_view().adapter_exact_seal(&receipt).await?,
                        };
                        Ok((receipt, seal))
                    }).await;
                    let appended = result.as_ref().is_ok_and(|(receipt, _)| {
                        !receipt.replayed && matches!(receipt.adapter, Some(rtdb_tx::adapter_request::Evidence::Applied { .. }))
                    });
                    status.publish(&database);
                    let _ = reply.send(result);
                    if appended && upload.is_none() {
                        upload = start_cut(&mut database).await;
                        status.publish(&database);
                    }
                }
                Submission::BindSource { retry_key, request, reply } => {
                    let result = Box::pin(async {
                        database.source_ingest().bind_source(&retry_key, *request).await
                    }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::UnbindSource { retry_key, reply } => {
                    let result = Box::pin(async { database.source_ingest().unbind_source(&retry_key).await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::RestartSource { bound_at, reply } => {
                    let result = Box::pin(async { database.source_ingest().restart_source(bound_at).await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::HaltSource { bound_at, reason, reply } => {
                    let result = Box::pin(async { database.source_ingest().halt_source(bound_at, reason).await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::LeaseReleased { generation, reply } => {
                    let result = Box::pin(async { database.source_ingest().lease_released(generation).await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::Ingest(batch, reply) => {
                    let result = Box::pin(async { database.source_ingest().ingest(*batch).await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::Erasure(request, reply) => {
                    let result = Box::pin(async { database.writes().apply_erasure(&request).await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Submission::Publication(record, reply) => {
                    if upload.is_none() {
                        upload = start_cut(&mut database).await;
                        status.publish(&database);
                    }
                    if upload.is_some() {
                        let class = {
                            let head = database.head();
                            let rewrite = rtdb_maintenance::cap_rewrite(&head.catalog, &head.meta, record.record()).await.unwrap_or_else(|error| {
                                tracing::warn!(code = %error.code, "A derived publication's cap rewrite could not be classified; it waits as a compaction");
                                None
                            });
                            DerivedClass::of(record.record(), |erase| database.erasure().erasure_deadline(erase), rewrite)
                        };
                        if let Err((_, reply)) = waiting.offer(class, record, reply) {
                            let _ = reply.send(Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/derived-waiting-full",
                                "Derived publications are waiting for the flush cut in progress")));
                        }
                    } else {
                        let result = Box::pin(database.flush_writer().publish_derived(*record)).await;
                        status.publish(&database);
                        let _ = reply.send(result);
                    }
                }
            }
        }
    }
}

/// Captures a flush cut between append groups, then uploads its files while the actor accepts more work.
async fn start_cut(database: &mut WriterCore) -> Option<AbortOnDropHandle<Result<UploadedCut>>> {
    let begun = Box::pin(async {
        let Ok(writer_epoch) = database.authority() else { return Ok(None) };
        database.flush_writer().begin_cut(writer_epoch, super::flush::Trigger::Policy).await
    }).await;
    match begun {
        Ok(cut) => cut.map(|cut| AbortOnDropHandle::new(tokio::spawn(cut.upload()))),
        Err(error) => {
            tracing::warn!(code = %error.code, "A flush cut did not begin; the next group retries it");
            None
        }
    }
}

/// Appends an uploaded cut's publications and its `RootPublish` between append groups, then admits what waited for it:
/// erasure rewrites, then a catalog-only root, then the other derived publications.
async fn finish_cut(
    database: &mut WriterCore,
    status: &Observations,
    uploaded: std::result::Result<Result<UploadedCut>, tokio::task::JoinError>,
    waiting: &mut Waiting,
) {
    let finished = match uploaded {
        Ok(Ok(uploaded)) => match database.authority() {
            Ok(writer_epoch) => Box::pin(database.flush_writer().finish_cut(writer_epoch, uploaded)).await.map(drop),
            Err(error) => Err(error),
        },
        Ok(Err(error)) => Err(error),
        Err(_) => Err(Anomaly::fault("rtdb/flush", "The flush cut's upload stopped")),
    };
    if let Err(error) = finished {
        tracing::warn!(code = %error.code, "A flush cut did not finish; the next group resumes it");
    }
    let mut resealed = false;
    for (class, record, reply) in waiting.drain() {
        if !matches!(class, DerivedClass::Erasure { .. }) && !std::mem::replace(&mut resealed, true)
            && let Ok(writer_epoch) = database.authority()
            && let Err(error) = Box::pin(database.flush_writer().publish_catalog(writer_epoch)).await
        {
            tracing::warn!(code = %error.code, "A catalog-only root after a flush cut was not published; the next gap retries it");
        }
        let result = Box::pin(database.flush_writer().publish_derived(*record)).await;
        status.publish(database);
        let _ = reply.send(result);
    }
    if !resealed
        && let Ok(writer_epoch) = database.authority()
        && let Err(error) = Box::pin(database.flush_writer().publish_catalog(writer_epoch)).await
    {
        tracing::warn!(code = %error.code, "A catalog-only root after a flush cut was not published; the next gap retries it");
    }
    status.publish(database);
}

/// Which derived publications a flush cut admits first once it is published: by deadline, so a backlog of compactions
/// never holds an erasure past its δ_e, then the cap rewrites that give a fork's accelerators back.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum DerivedClass {
    /// A rewrite that absorbs an erase, admitted by that erase's δ_e: a fork child has one open for each erase of its
    /// own and each ancestor notice it applied. An erase whose δ_e cannot be read is due now.
    Erasure { deadline: Timestamp },
    /// A cap rewrite of a table whose files carry derived indexes, which its partition's accelerators wait for.
    RestoreIndexes,
    Compaction,
    /// A rewrite that removes one file the compaction horizon emptied, which frees storage and nothing else.
    Horizon,
    /// A cap rewrite of a table no accelerator answers for.
    Materialize,
}

impl DerivedClass {
    /// `rewrite` is what [`rtdb_maintenance::cap_rewrite`] answered for `record`.
    pub(super) fn of(
        record: &PublishRecord, deadline_of: impl Fn(rtdb_value::coord::Version) -> Result<Timestamp>, rewrite: Option<CapRewrite>,
    ) -> Self {
        let publication = record.publication();
        if let Some(erase) = publication.absorbs_erase {
            let deadline = deadline_of(erase).unwrap_or_else(|error| {
                tracing::error!(metric = "rtdb_erasure_deadline_unknown", erase = erase.0, %error,
                    "An erasure rewrite's deadline is unknown; it is admitted as due now");
                Timestamp::MIN
            });
            Self::Erasure { deadline }
        } else if let Some(rewrite) = rewrite {
            match rewrite {
                CapRewrite::Indexed => Self::RestoreIndexes,
                CapRewrite::Unindexed => Self::Materialize,
            }
        } else if publication.horizon.is_some() && publication.tail.is_none() && publication.inputs.len() == 1
            && publication.outputs.is_empty()
        {
            Self::Horizon
        } else {
            Self::Compaction
        }
    }
}

const WAITING_CAPACITY: usize = 16;

/// Passive: the bounded slot of derived publications a flush cut in progress holds back.
#[derive(Default)]
pub(super) struct Waiting {
    entries: Vec<(DerivedClass, u64, Box<PublicationRequest>, Reply<CatalogDecision>)>,
    arrivals: u64,
    #[cfg(test)]
    held: Arc<std::sync::atomic::AtomicUsize>,
}

impl Waiting {
    /// Holds `record` until the cut is published, or hands it back when the slot is full.
    pub(super) fn offer(&mut self, class: DerivedClass, record: Box<PublicationRequest>, reply: Reply<CatalogDecision>)
        -> std::result::Result<(), (Box<PublicationRequest>, Reply<CatalogDecision>)>
    {
        if self.entries.len() >= WAITING_CAPACITY {
            return Err((record, reply));
        }
        self.arrivals += 1;
        self.entries.push((class, self.arrivals, record, reply));
        #[cfg(test)]
        self.held.store(self.entries.len(), std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    /// Every waiting publication, in admission order: by class, erasures by deadline, then by arrival.
    pub(super) fn drain(&mut self) -> Vec<(DerivedClass, Box<PublicationRequest>, Reply<CatalogDecision>)> {
        let mut entries = std::mem::take(&mut self.entries);
        #[cfg(test)]
        self.held.store(0, std::sync::atomic::Ordering::SeqCst);
        entries.sort_by_key(|(class, arrival, ..)| (*class, *arrival));
        entries.into_iter().map(|(class, _, record, reply)| (class, record, reply)).collect()
    }
}

async fn burst(
    database: &mut WriterCore,
    status: &Observations,
    input: &mut mpsc::Receiver<Submission>,
    barrier: &mut Option<Submission>,
    controls: &mut mpsc::Receiver<Control>,
    pending: &mut Option<Control>,
    first: Work,
) {
    let mut queued = vec![first];
    fill(input, barrier, &mut queued, CAPACITY);
    let mut staged = VecDeque::new();
    let mut joined = JoinedRetries::default();
    stage_batch(database, &mut staged, &mut joined, queued).await;
    let mut input_open = true;
    let mut controls_open = true;
    while let Some(front) = staged.front() {
        let authority = database.write_view().append_authority(front.write.entry.epoch);
        let authority = match authority {
            Ok(authority) => authority,
            Err(error) => {
                fail(
                    database,
                    status,
                    &mut staged,
                    &mut joined,
                    Vec::new(),
                    AttemptError::Local(error),
                )
                .await;
                return;
            }
        };
        let mut writes = Vec::new();
        let mut waiters = Vec::new();
        let mut position = front.write.at;
        while writes.len() < CAPACITY
            && staged.front().is_some_and(|next| next.write.at == position)
        {
            let Staged {
                work,
                write,
            } = staged.pop_front().expect("checked queue");
            position = Lsn(write.at.0.saturating_add(1));
            writes.push(write);
            waiters.push(work);
        }
        let append_count = writes.len();
        let result = {
            let append = authority.append(writes, 0);
            tokio::pin!(append);
            loop {
                let occupied = staged.len() + append_count + joined.len();
                tokio::select! {
                    result = &mut append => break result,
                    control = controls.recv(), if controls_open && pending.is_none() => {
                        controls_open = control.is_some();
                        *pending = control;
                    }
                    submission = input.recv(), if input_open && pending.is_none() && barrier.is_none() && occupied < CAPACITY => {
                        match submission {
                            Some(Submission::Write(work)) if work.batchable() => {
                                let mut group = vec![work];
                                fill(input, barrier, &mut group, CAPACITY - occupied);
                                stage_batch(database, &mut staged, &mut joined, group).await;
                            }
                            Some(submission) => *barrier = Some(submission),
                            None => input_open = false,
                        }
                    }
                }
            }
        };
        let Appended { accepted, frame_digests, .. } = match result {
            Ok(appended) => appended,
            Err(error) => {
                fail(database, status, &mut staged, &mut joined, waiters, error).await;
                return;
            }
        };
        let positions: Vec<_> = accepted.writes().iter().map(|write| write.at).collect();
        let mut receipts = match database.writes().publish_staged(authority.writer_epoch, accepted, frame_digests).await {
            Ok(receipts) => receipts.into_iter(),
            Err(error) => {
                fail(database, status, &mut staged, &mut joined, waiters, AttemptError::Local(error)).await;
                return;
            }
        };
        status.publish(database);
        for (work, position) in waiters.into_iter().zip(positions) {
            let result = match receipts.next() {
                Some(receipt)
                    if database.state().stream.lsn(Version(receipt.basis.position())) == Some(position)
                        && receipt.key == work.key().key =>
                {
                    Ok(receipt)
                }
                _ => Err(missing_receipt()),
            };
            joined.answer(database, work, result).await;
        }
    }
}

fn fill(
    input: &mut mpsc::Receiver<Submission>,
    barrier: &mut Option<Submission>,
    queued: &mut Vec<Work>,
    limit: usize,
) {
    while barrier.is_none() && queued.len() < limit {
        match input.try_recv() {
            Ok(Submission::Write(work)) if work.batchable() => queued.push(work),
            Ok(submission) => *barrier = Some(submission),
            Err(_) => break,
        }
    }
}

async fn stage_batch(
    database: &mut WriterCore, staged: &mut VecDeque<Staged>, joined: &mut JoinedRetries, queued: Vec<Work>,
) {
    let mut distinct = Vec::new();
    let mut keys = BTreeSet::new();
    for work in queued {
        let key = work.key();
        if keys.contains(&key) {
            stage_distinct_batch(database, staged, joined, std::mem::take(&mut distinct)).await;
            keys.clear();
        }
        if database.write_state.writer.as_ref().is_some_and(|writer| writer.pipeline.is_deciding(&key.key, key.namespace)) {
            joined.0.entry(key).or_default().push(work);
        } else {
            keys.insert(key);
            distinct.push(work);
        }
    }
    if !distinct.is_empty() {
        stage_distinct_batch(database, staged, joined, distinct).await;
    }
}

async fn stage_distinct_batch(
    database: &mut WriterCore, staged: &mut VecDeque<Staged>, joined: &mut JoinedRetries, queued: Vec<Work>,
) {
    if queued.len() > 1
        && queued
            .iter()
            .all(|work| work.scope.is_none())
    {
        let requests: Vec<_> = queued.iter().map(|work| work.request.clone()).collect();
        let claims = VerifiedClaims::union(queued.iter().map(|work| &work.claims));
        let decisions = database.writes().decide_group(&requests, &claims).await;
        for (work, decision) in queued.into_iter().zip(decisions) {
            stage(database, staged, joined, work, decision).await;
        }
    } else {
        for work in queued {
            let decision = database.writes().decide_one(
                &work.request,
                work.scope.as_ref().map(Scope::authority),
                &work.claims,
            ).await;
            stage(database, staged, joined, work, decision).await;
        }
    }
}

async fn stage(
    database: &WriterCore,
    staged: &mut VecDeque<Staged>,
    joined: &mut JoinedRetries,
    work: Work,
    decision: Result<Planned>,
) {
    match decision {
        Ok(Planned::Append(write)) => staged.push_back(Staged {
            work,
            write,
        }),
        Ok(Planned::Answer(receipt)) => joined.answer(database, work, Ok(receipt)).await,
        Err(error) => joined.fail(work, error),
    }
}

#[derive(Default)]
struct JoinedRetries(BTreeMap<TxKey, Vec<Work>>);

impl JoinedRetries {
    fn len(&self) -> usize { self.0.values().map(Vec::len).sum() }

    async fn answer(&mut self, database: &WriterCore, work: Work, result: Result<Receipt>) {
        let receipt = match result {
            Ok(receipt) => receipt,
            Err(error) => return self.fail(work, error),
        };
        if let Some(retries) = self.0.remove(&work.key()) {
            for retry in retries {
                let answer = match receipt.replay_for(&work.request, &retry.request) {
                    Ok(replayed) => database.write_view().project_receipt(replayed, retry.scope.as_ref().map(Scope::authority)).await,
                    Err(error) => Err(error),
                };
                let _ = retry.reply.send(answer);
            }
        }
        let answer = database.write_view().project_receipt(receipt, work.scope.as_ref().map(Scope::authority)).await;
        let _ = work.reply.send(answer);
    }

    fn fail(&mut self, work: Work, error: Anomaly) {
        if let Some(retries) = self.0.remove(&work.key()) {
            for retry in retries {
                let _ = retry.reply.send(Err(error.clone()));
            }
        }
        let _ = work.reply.send(Err(error));
    }
}

async fn fail(
    database: &mut WriterCore,
    status: &Observations,
    staged: &mut VecDeque<Staged>,
    joined: &mut JoinedRetries,
    waiters: Vec<Work>,
    error: AttemptError,
) {
    let error = database.writes().append_failed(error).await;
    status.publish(database);
    for work in waiters {
        joined.fail(work, error.clone());
    }
    for Staged { work, .. } in staged.drain(..) {
        joined.fail(work, Anomaly::new(
            AnomalyCategory::Interrupted,
            "rtdb/speculative-write-withdrawn",
            "An earlier append failed. Recover the write outcome with TxStatus",
        ));
    }
    if database.write_state.writer.is_some() {
        database.writes().recover_after_failure().await;
    } else if let Err(error) = database.refresh().await {
        tracing::warn!(database = %database.options.database, code = %error.code, "Refresh after a failed write did not finish; the next read retries it");
    }
    status.publish(database);
}

#[expect(clippy::large_enum_variant, reason = "both variants are large, and a plan moves once from decision to append")]
pub(super) enum Planned {
    Answer(Receipt),
    Append(Append),
}

impl Planned {
    pub(super) fn holding(self, admission: Admission) -> Self {
        match self {
            Self::Append(write) => Self::Append(Append { _admission: Some(admission), ..write }),
            answer @ Self::Answer(_) => answer,
        }
    }
}

/// Prefetches the first-round keys of `request` within its admission and decides; a decision that names more keys prefetches them at the same cut and decides again (§2.5).
pub(super) async fn resolve_rounds(
    pipeline: &mut SpeculativeHead,
    buffers: &Arc<BufferPool>,
    request: &Transact,
    authority: Option<ScopedTransact<'_>>,
    admission: &mut Admission,
    decide: impl FnMut(&mut SpeculativeHead, &ReadSet) -> Result<Decision>,
) -> Result<Decision> {
    let head = pipeline.read_head(request)?;
    let keys = pipeline.read_keys(request, authority);
    resolve_prefetched(pipeline, head, buffers, keys, admission, decide).await
}

async fn resolve_prefetched(
    pipeline: &mut SpeculativeHead,
    head: HeadState,
    buffers: &Arc<BufferPool>,
    keys: BTreeSet<ReadKey>,
    admission: &mut Admission,
    mut decide: impl FnMut(&mut SpeculativeHead, &ReadSet) -> Result<Decision>,
) -> Result<Decision> {
    let cut = head.cut();
    let mut reads = prefetch(&head, buffers, &keys, cut, admission).await?;
    loop {
        match pipeline.within_room(admission.staging_room(), |pipeline| decide(pipeline, &reads))? {
            Decision::NeedReads(more) => reads.merge(prefetch(&head, buffers, &more, cut, admission).await?)?,
            decided @ Decision::Append { .. } => {
                admission.hold_staged(pipeline.newest_staged_bytes())?;
                return Ok(decided);
            }
            decided => return Ok(decided),
        }
    }
}

/// Decides at the proposed versions and time, and takes them if the decision appends.
#[allow(clippy::too_many_arguments)]
pub(super) async fn resolve_at_next(
    writer: &mut Speculation,
    stream: FrameCoordinates,
    grant: super::sequencer::Grant,
    buffers: &Arc<BufferPool>,
    request: &Transact,
    authority: Option<ScopedTransact<'_>>,
    admission: &mut Admission,
    mut decide: impl FnMut(&mut SpeculativeHead, Frame, &ReadSet) -> Result<Decision>,
) -> Result<Decision> {
    let decision = resolve_rounds(&mut writer.pipeline, buffers, request, authority, admission,
        |pipeline, reads| decide(pipeline, grant.frame(), reads)).await?;
    writer.took(stream, grant, &decision)?;
    Ok(decision)
}


pub(super) struct WriteState {
    pub(super) writer: Option<Speculation>,
    /// Bytes admitted before they are absorbed into a flush.
    pub(super) unpublished: Arc<UnpublishedBudget>,
    #[cfg(test)]
    pub(super) waiting_held: Arc<std::sync::atomic::AtomicUsize>,
}

impl WriteState {
    pub(super) fn new(unpublished: Arc<UnpublishedBudget>) -> Self {
        Self {
            writer: None,
            unpublished,
            #[cfg(test)]
            waiting_held: Arc::default(),
        }
    }
}

pub struct Writes<'a> {
    pub(super) database: &'a mut WriterCore,
}

impl WriterCore {
    pub fn writes(&mut self) -> Writes<'_> {
        Writes { database: self }
    }
}

pub struct WriteView<'a> {
    pub(super) database: &'a WriterCore,
}

impl WriterCore {
    pub fn write_view(&self) -> WriteView<'_> {
        WriteView { database: self }
    }
}

impl WriteView<'_> {
    /// A read-only query at the durable head, its prefetched rows reserved from the read budget.
    pub(super) async fn durable_lookup<T>(
        &self, first: BTreeSet<ReadKey>, mut query: impl FnMut(&TransactState, &ReadSet) -> Result<Lookup<T>>,
    ) -> Result<(T, ReadSet)> {
        let state = self.database.durable_transactions().clone();
        let mut admission = Admission::read(&self.database.options.memory)?;
        read_until(state.head(), &self.database.buffers, &mut admission, first, |set| query(&state, set)).await
    }

    async fn retry_receipt(&self, request: &Transact, scope: Option<ScopedTransact<'_>>) -> Result<Option<Receipt>> {
        self.database.require_locally_clear()?;
        if request.adapter_submit().is_some() {
            return Ok(None);
        }
        if self.database.seat.health.prefix().is_none() {
            return Err(no_writer());
        }
        let namespace = scope.map(|scope| scope.receipt_namespace);
        let key = TransactState::anchored_receipt_read_key(&request.key, request.receipt_namespace(namespace), request.anchor);
        self.durable_lookup(BTreeSet::from([key]), |state, reads| state.retry_receipt(reads, request, namespace))
            .await.map(|(receipt, _)| receipt)
    }

    pub(super) async fn retry_source(&self, retry: &SourceRetry) -> Result<Option<Receipt>> {
        self.database.require_locally_clear()?;
        if self.database.seat.health.prefix().is_none() {
            return Err(no_writer());
        }
        let key = retry.key();
        let read = TransactState::receipt_read_key(&key.key, key.namespace);
        self.durable_lookup(BTreeSet::from([read]), |state, reads| state.source_retry(reads, retry))
            .await.map(|(receipt, _)| receipt)
    }

    pub(super) async fn retry_erasure(&self, request: &ErasureRequest) -> Result<Option<Receipt>> {
        self.database.require_locally_clear()?;
        if self.database.seat.health.prefix().is_none() {
            return Err(no_writer());
        }
        let read = TransactState::receipt_read_key(&request.key, None);
        self.durable_lookup(BTreeSet::from([read]), |state, reads| state.erasure_retry(reads, request))
            .await.map(|(receipt, _)| receipt)
    }

    async fn write_witness(&self, request: &Transact) -> Result<Option<rtdb_log::Witnessed>> {
        let Some(writer) = self.database.write_state.writer.as_ref() else {
            if request.validates_only() {
                return Ok(None);
            }
            return Err(no_writer());
        };
        writer.keeper_time.bounded().await.map(Some)
    }
}

impl Writes<'_> {
    /// Resolves and applies one local transaction in the serial order, as the pipeline's own transactions are.
    pub(super) async fn transact(&mut self, request: &Transact) -> Result<Receipt> {
        self.database.apply_serial_transaction(request, TransactionOrder::Local).await
    }

    pub(super) async fn apply_source(&mut self, step: &SourceStep) -> Result<Receipt> {
        let retry = step.retry()?;
        let mut retries = 0;
        loop {
            let result = Box::pin(self.apply_source_once(step, &retry)).await;
            if let Err(error) = &result {
                Box::pin(self.recover_after_failure()).await;
                if error.code == CENSUS_FENCE_ADVANCED && retries < 3 {
                    retries += 1;
                    continue;
                }
            }
            return result;
        }
    }

    pub async fn apply_erasure(&mut self, request: &ErasureRequest) -> Result<Receipt> {
        let mut retries = 0;
        loop {
            let result = Box::pin(self.apply_erasure_once(request)).await;
            if let Err(error) = &result {
                Box::pin(self.recover_after_failure()).await;
                if error.code == CENSUS_FENCE_ADVANCED && retries < 3 {
                    retries += 1;
                    continue;
                }
            }
            return result;
        }
    }

    async fn apply_erasure_once(&mut self, request: &ErasureRequest) -> Result<Receipt> {
        self.database.refresh_for_write().await?;
        if let Some(receipt) = self.database.write_view().retry_erasure(request).await? {
            if receipt.erasure.is_some() {
                self.database.erasure_work().finish_owed_erasure().await?;
            }
            return Ok(receipt);
        }
        self.database.erasure_work().finish_owed_erasure().await?;
        let mut admission = self.database.write_view().admit_erasure(request)?;
        let authority = self.database.authority()?;
        let writer = self.database.write_state.writer.as_ref().ok_or_else(no_writer)?;
        let witnessed = writer.keeper_time.bounded().await?;
        let commit_ts = self.database.commit_time_at(witnessed.upper()).await?;
        let stream = self.database.state().stream;
        let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
        let grant = writer.grant_witnessed(stream, &witnessed)?;
        let kernel = Request::Erasure(request.clone());
        let (head, reads) = writer.pipeline.read_keys_for(&kernel, None)?;
        let frame = grant.frame().with_commit_ts(commit_ts.max(writer.pipeline.meta().census_fold().moment_time()));
        let claims = VerifiedClaims::default();
        let context = rtdb_tx::decide::DecisionContext::for_kernel(frame, witnessed.lower(), Timestamp::MIN, &claims);
        let decision = resolve_prefetched(
            &mut writer.pipeline,
            head,
            &self.database.buffers,
            reads,
            &mut admission,
            |pipeline, reads| into_tx_decision(pipeline.decide_kernel(&kernel, reads, context)?),
        ).await?;
        writer.took(stream, grant, &decision)?;
        let planned = plan(decision, authority, stream)?.holding(admission);
        match planned {
            Planned::Answer(receipt) => {
                if receipt.erasure.is_some() {
                    self.database.erasure_work().finish_owed_erasure().await?;
                }
                Ok(receipt)
            }
            Planned::Append(write) => {
                let original = write.at;
                let (_, receipts) = self.commit_one(authority, write).await?;
                let version = self.database.state().stream.version(original)?.0;
                let receipt = receipt_for(receipts, version, &request.key)?;
                if receipt.erasure.is_some() {
                    self.database.erasure().write_owed_ledger_entry(receipt.basis.position()).await?;
                    self.database.erasure_work().refresh_ledgers().await?;
                    self.database.publish_exact_mirror();
                    self.database.erasure().report_due().await;
                }
                Ok(receipt)
            }
        }
    }

    async fn apply_source_once(&mut self, step: &SourceStep, retry: &SourceRetry) -> Result<Receipt> {
        if let Some(receipt) = self.database.write_view().retry_source(retry).await? {
            return Ok(receipt);
        }
        let mut admission = self.database.write_view().admit_source(step)?;
        let authority = self.database.authority()?;
        let writer = self.database.write_state.writer.as_ref().ok_or_else(no_writer)?;
        let witnessed = writer.keeper_time.bounded().await?;
        let commit_ts = self.database.commit_time_at(witnessed.upper()).await?;
        let stream = self.database.state().stream;
        let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
        let grant = writer.grant_witnessed(stream, &witnessed)?;
        let kernel = Request::Source(step.clone());
        let (head, reads) = writer.pipeline.read_keys_for(&kernel, None)?;
        let frame = grant.frame().with_commit_ts(commit_ts.max(writer.pipeline.meta().census_fold().moment_time()));
        let claims = VerifiedClaims::default();
        let context = rtdb_tx::decide::DecisionContext::for_kernel(frame, witnessed.lower(), Timestamp::MIN, &claims);
        let decision = resolve_prefetched(
            &mut writer.pipeline,
            head,
            &self.database.buffers,
            reads,
            &mut admission,
            |pipeline, reads| into_tx_decision(pipeline.decide_kernel(&kernel, reads, context)?),
        ).await?;
        writer.took(stream, grant, &decision)?;
        let planned = plan(decision, authority, stream)?.holding(admission);
        match planned {
            Planned::Answer(receipt) => Ok(receipt),
            Planned::Append(write) => {
                let position = stream.version(write.at)?.0;
                let (_, receipts) = self.commit_one(authority, write).await?;
                receipt_for(receipts, position, &retry.key().key)
            }
        }
    }

    pub(super) async fn decide_one(
        &mut self,
        request: &Transact,
        scope: Option<ScopedTransact<'_>>,
        claims: &dyn ClaimVerifier,
    ) -> Result<Planned> {
        if let Some(receipt) = self.database.write_view().retry_receipt(request, scope).await? {
            return Ok(Planned::Answer(receipt));
        }
        if request.uses_erasure() {
            self.database.erasure_work().finish_owed_erasure().await?;
        }
        let mut admission = self.database.write_view().admit(request)?;
        let buffers = Arc::clone(&self.database.buffers);
        let witnessed = self.database.write_view().write_witness(request).await?;
        let features = self.database.write_view().write_features();
        let kernel = Request::Write(Box::new(request.clone()));
        let write_features = if scope.is_some() { SCOPED_FEATURES } else { features };
        let write_ctx = rtdb_tx::decide::WriteContext::new(write_features, claims, scope);
        if request.validates_only() {
            let now = match witnessed {
                Some(time) => time.lower(),
                None if request.window.not_before.is_some() || request.window.not_after.is_some() => self.database.keeper_time().await?.lower,
                None => self.database.durable_transactions().cut().system_time,
            };
            let mut validating = match self.database.write_state.writer.as_ref().filter(|writer| !writer.recovering) {
                Some(_) => None,
                None => Some(self.database.write_view().new_pipeline()?),
            };
            let pipeline = match validating.as_mut() {
                Some(pipeline) => pipeline,
                None => &mut self.database.write_state.writer.as_mut().ok_or_else(no_writer)?.pipeline,
            };
            // A validation answers at the durable head and takes no position.
            let (head, reads) = pipeline.read_keys_for(&kernel, scope)?;
            let context = rtdb_tx::decide::DecisionContext::for_write(Frame::at(Version(0)), now, write_ctx);
            return match resolve_prefetched(
                pipeline,
                head,
                &buffers,
                reads,
                &mut admission,
                |pipeline, reads| into_tx_decision(pipeline.decide_kernel(&kernel, reads, context)?),
            ).await? {
                Decision::Answer(receipt) => Ok(Planned::Answer(receipt)),
                Decision::NotYet { retry_after } => Err(rtdb_tx::decide::window_pending(retry_after)),
                Decision::Append { .. } | Decision::NeedReads(_) => Err(order_error("Validation allocated a log record")),
            };
        }
        let witnessed = witnessed.ok_or_else(no_writer)?;
        let now = witnessed.lower();
        let writer_epoch = self.database.authority()?;
        let commit_ts = self.database.commit_time_at(witnessed.upper()).await?;
        let stream = self.database.state().stream;
        let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
        let grant = writer.grant_witnessed(stream, &witnessed)?;
        let (head, reads) = writer.pipeline.read_keys_for(&kernel, scope)?;
        let context = rtdb_tx::decide::DecisionContext::for_write(grant.frame().with_commit_ts(commit_ts), now, write_ctx);
        let decision = resolve_prefetched(
            &mut writer.pipeline,
            head,
            &buffers,
            reads,
            &mut admission,
            |pipeline, reads| into_tx_decision(pipeline.decide_kernel(&kernel, reads, context)?),
        ).await?;
        writer.took(stream, grant, &decision)?;
        plan(decision, writer_epoch, stream).map(|planned| planned.holding(admission))
    }

    async fn decide_group(
        &mut self,
        requests: &[Transact],
        claims: &dyn ClaimVerifier,
    ) -> Vec<Result<Planned>> {
        let features = self.database.write_view().write_features();
        let buffers = Arc::clone(&self.database.buffers);
        let mut decisions = Vec::with_capacity(requests.len());
        let mut group_commit_time = None;
        for request in requests {
            let decision = async {
                if let Some(receipt) = self.database.write_view().retry_receipt(request, None).await? {
                    return Ok(Planned::Answer(receipt));
                }
                let mut admission = self.database.write_view().admit(request)?;
                let writer_epoch = self.database.authority()?;
                let witnessed = self.database.write_view().write_witness(request).await?.ok_or_else(no_writer)?;
                let commit_ts = match group_commit_time {
                    Some(time) => time,
                    None => {
                        let time = self.database.commit_time_at(witnessed.upper()).await?;
                        group_commit_time = Some(time);
                        time
                    }
                };
                let now = witnessed.lower();
                if self.database.authority()?.epoch != writer_epoch.epoch { return Err(no_writer()); }
                let stream = self.database.state().stream;
                let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
                let commit_ts = commit_ts.max(writer.pipeline.meta().census_fold().moment_time());
                let commit_ts = commit_ts.max(witnessed.upper());
                let grant = writer.grant_witnessed(stream, &witnessed)?;
                let kernel = Request::Write(Box::new(request.clone()));
                let (head, reads) = writer.pipeline.read_keys_for(&kernel, None)?;
                let context = rtdb_tx::decide::DecisionContext::for_write(
                    grant.frame().with_commit_ts(commit_ts),
                    now,
                    rtdb_tx::decide::WriteContext::new(features, claims, None),
                );
                let decision = resolve_prefetched(
                    &mut writer.pipeline,
                    head,
                    &buffers,
                    reads,
                    &mut admission,
                    |pipeline, reads| into_tx_decision(pipeline.decide_kernel(&kernel, reads, context)?),
                ).await?;
                writer.took(stream, grant, &decision)?;
                plan(decision, writer_epoch, stream).map(|planned| planned.holding(admission))
            }.await;
            decisions.push(decision);
        }
        decisions
    }

    pub(super) async fn publish_staged(
        &mut self,
        writer_epoch: AppendAuthority,
        accepted: Acknowledged<Append>,
        frame_digests: Vec<[u8; 32]>,
    ) -> Result<Vec<Receipt>> {
        self.database.require_quarantine_clear().await?;
        let (cut, writes, charges, tail) = accepted.into_parts();
        if frame_digests.len() != writes.len() {
            return Err(order_error("The acknowledged group does not index every frame"));
        }
        if !acknowledged::belongs_to(&cut, self.database.db_log.number(), writer_epoch.epoch.0) {
            return Err(order_error("The acknowledged group belongs to a different database log or writer epoch"));
        }
        let through = Lsn(cut.through);
        let before = writes.first().ok_or_else(|| order_error("The acknowledged group is empty"))?.at.0 - 1;
        let reload = writes.iter().any(|write| reload_writer_fold(&write.entry.sections));
        let writer_history_floor = writes.iter()
            .filter_map(|write| {
                write.entry.sections
                    .decode_section::<rtdb_fold_persisted::sections::RootPublish>()
                    .ok()
                    .flatten()
                    .map(|root| root.0.writer_history_floor)
            })
            .max()
            .unwrap_or(0);
        if self.database.seat.health.prefix().is_none() {
            self.database.catch_up(through).await?;
        }
        let stream = self.database.state().stream;
        let mut anchors = Vec::new();
        for write in &writes {
            anchors.extend(write.entry.witnessed.iter()
                .map(|folded| FoldMetaEffect::Witnessed { lo: Timestamp(folded.witness.lo) }));
            let version = stream.version(write.at)?.0;
            anchors.extend(control_effect(&write.entry.record, version));
            anchors.extend(section_control_effects(&write.entry.sections, version)?);
        }
        let mut state = self.database.seat.health.take_ready().ok_or_else(no_writer)?;
        // Each admission drops here, once its batch is in the live index.
        for ((Append { at, entry, .. }, charge), exact) in writes.into_iter().zip(charges).zip(frame_digests) {
            if at > state.head {
                // A failed entry may have applied part of itself, so the state is no longer a prefix of the log.
                let applied = match state.make_resident(at, &entry).await {
                    Ok(()) => state.apply(at, entry, charge),
                    Err(error) => Err(error),
                };
                #[cfg(test)]
                let applied = match self.database.apply_fault.take() { Some(fault) => Err(fault), None => applied };
                if let Err(error) = applied {
                    self.withdraw_writer();
                    return Err(error);
                }
                if at == through {
                    state.read_back(tail, exact);
                } else {
                    state.index_frame(at, exact);
                }
            }
        }
        self.database.install_committed(state);
        self.database.require_authority(writer_epoch)?;
        let segment_base = self.database.db_log.seat().ok_or_else(no_writer)?.segment().genesis.predecessor_end().0;
        if before <= segment_base {
            self.database.write_view().keep_rolled_evidence(writer_epoch).await?;
        }
        let pack_records = super::cut_evidence::PACK_RECORDS;
        if before.saturating_sub(segment_base) / pack_records < through.0.saturating_sub(segment_base) / pack_records {
            self.database.write_view().keep_full_evidence_packs(writer_epoch, through).await?;
        }
        let stream = self.database.state().stream;
        let folded = self.database.state().transactions.head().clone();
        let reloaded = reload.then(|| self.database.write_view().new_pipeline()).transpose()?;
        let writer = self.database.write_state
            .writer
            .as_mut()
            .filter(|writer| !writer.recovering && writer.writer_epoch.epoch == writer_epoch.epoch)
            .ok_or_else(no_writer)?;
        if let Some(pipeline) = reloaded {
            writer.pipeline = pipeline;
            writer.acknowledged = through;
            return Ok(Vec::new());
        }
        for anchor in anchors {
            writer.pipeline.fold_control(anchor)?;
        }
        writer.pipeline.compact_writer_history(writer_history_floor)?;
        match writer.pipeline.acknowledge(stream.version(through)?.0) {
            Ok(receipts) => {
                writer.acknowledged = through;
                // Catalog records fold only through replay; the pipeline adopts the head that absorbed them.
                if writer.pipeline.durable().cut() == folded.cut() {
                    writer.pipeline.durable_mut().rebase(folded)?;
                }
                Ok(receipts)
            }
            Err(error) => {
                self.withdraw_writer();
                Err(error)
            }
        }
    }

    async fn append_failed(&mut self, error: AttemptError) -> Anomaly {
        if let AttemptError::SegmentLog(SegmentLogError::Equivocated { held, sent }) = error {
            let incident = WriterEquivocation { database: self.database.options.database, held, sent };
            let error = incident.raise();
            self.database.quarantine_writer(held, sent).await;
            return error;
        }
        self.begin_write_recovery(error)
    }

    pub(super) fn begin_write_recovery(&mut self, error: AttemptError) -> Anomaly {
        // Logkeeper's contract: "Expired: nothing of this batch was appended; retry on a new segment at the same
        // position."
        let definite = matches!(error, AttemptError::SegmentLog(SegmentLogError::Expired | SegmentLogError::Ended { split: true, .. }) | AttemptError::BeforeAppend(_));
        let expired = matches!(error, AttemptError::SegmentLog(SegmentLogError::Expired));
        let anomaly = match error {
            AttemptError::SegmentLog(
                error @ (SegmentLogError::Fenced | SegmentLogError::Unauthorized | SegmentLogError::Ended { .. }),
            ) => self.mutation_failed(error),
            AttemptError::SegmentLog(error) => super::segment_log_error(error),
            AttemptError::Local(error) | AttemptError::BeforeAppend(error) => error,
        };
        if definite && anomaly.code == WRITER_QUARANTINED {
            self.withdraw_writer();
            return anomaly;
        }
        let pressure = anomaly.code == "rtdb/log-flush-pressure";
        if pressure || self.database.db_log.quota_bytes().is_some() && anomaly.code == "rtdb/log-full" {
            self.note_flush_pressure();
        }
        let local_expired_reset = expired
            && self.database.db_log.seat().is_some_and(|seat| seat.stand().fence_seen())
            && self.database.seat.health.prefix().is_some();
        let stream = local_expired_reset
            .then(|| self.database.seat.health.prefix().map(|state| state.stream))
            .flatten();
        if let Some(writer) = &mut self.database.write_state.writer {
            tracing::debug!(database = %self.database.options.database, epoch = ?writer.writer_epoch.epoch,
                refusal = %anomaly.code, "Recovering the log writer after an interrupted write");
            writer.pipeline.withdraw();
            let resumed = stream.and_then(|stream| {
                writer.pipeline.resume().ok()?;
                let acknowledged = writer.acknowledged;
                let decided = Version(writer.pipeline.decided_through()).max(stream.version(acknowledged).ok()?);
                let next_lsn = next(acknowledged).ok()?.max(next(stream.own_lsn(decided).ok()?).ok()?);
                writer.sequencer.resume(decided);
                writer.next = next_lsn;
                Some(())
            });
            writer.recovering = resumed.is_none();
        }
        if pressure || definite { anomaly } else { interrupted(anomaly) }
    }

    /// Recovers a writer that a failed write left recovering. The failed write keeps its own error. A recovery that
    /// does not finish leaves the writer recovering, or withdraws it, so the next write retries it.
    pub(super) async fn recover_after_failure(&mut self) {
        if let Err(error) = self.recover_writer().await {
            tracing::warn!(database = %self.database.options.database, code = %error.code,
                message = error.message.as_deref().unwrap_or(""), "Writer recovery after a failed write did not finish");
        }
    }

    pub(super) async fn recover_writer(&mut self) -> Result<()> {
        Box::pin(async move {
        let Some(writer) = self.database.write_state.writer.as_ref().filter(|writer| writer.recovering) else {
            return Ok(());
        };
        let writer_epoch = writer.writer_epoch;
        let acknowledged = writer.acknowledged;
        self.database.require_authority(writer_epoch)?;
        // A recovering writer reads the head under its own writer epoch: a fenced or ended log refuses it.
        let Some(head) = self.database.db_log.fresh_head().await.and_then(|head| head.held_at(writer_epoch.epoch)).map_err(super::segment_log_error)? else {
            self.database.seat.epoch = None;
            self.withdraw_writer();
            return Err(no_writer());
        };
        self.database.catch_up(head).await?;
        self.database.require_authority(writer_epoch)?;
        self.database.write_view().keep_rolled_evidence(writer_epoch).await?;
        self.database.write_view().keep_full_evidence_packs(writer_epoch, head).await?;
        let state = self.database.seat.health.prefix().ok_or_else(no_writer)?;
        if head < acknowledged {
            // The writer acknowledged commits the log no longer holds.
            self.withdraw_writer();
            return Err(rtdb_log::segment_log::log_head_regressed(head, acknowledged));
        }
        if state.epoch > writer_epoch.epoch || acknowledged.0.saturating_add(1) < state.floor.0 {
            self.withdraw_writer();
            return Err(no_writer());
        }
        let stream = state.stream;
        let reload = state.entry_sections.iter().enumerate().any(|(offset, sections)| {
            state.floor.0 + offset as u64 > acknowledged.0
                && reload_writer_fold(sections)
        });
        if reload {
            let pipeline = self.database.write_view().new_pipeline()?;
            let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
            writer.pipeline = pipeline;
            writer.next = next(head)?;
            writer.sequencer.resume(stream.version(head)?);
            writer.acknowledged = head;
            writer.recovering = false;
            return Ok(());
        }
        let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
        for (offset, record) in state.records.iter().enumerate() {
            let position = state.floor.0 + offset as u64;
            if position <= acknowledged.0 {
                continue;
            }
            let logical = stream.version(Lsn(position))?.0;
            let sections = &state.entry_sections[offset];
            if let Some(batch) = sections.decode_section::<rtdb_fold_persisted::sections::TxBatch>()? {
                writer.pipeline.recover(logical, &batch.payload)?;
            } else {
                if let Some(root) = sections.decode_section::<rtdb_fold_persisted::sections::RootPublish>()? {
                    writer.pipeline.compact_writer_history(root.0.writer_history_floor)?;
                }
                if let Some(effect) = control_effect(record, logical) {
                    writer.pipeline.fold_control(effect)?;
                }
                for effect in section_control_effects(sections, logical)? {
                    writer.pipeline.fold_control(effect)?;
                }
            }
            writer.acknowledged = Lsn(position);
        }
        if let Some(lo) = state.transactions.head().meta.witnessed_lo() {
            writer.pipeline.fold_control(FoldMetaEffect::Witnessed { lo })?;
        }
        writer.pipeline.resume()?;
        // A durable timed write keeps its terminal slot, which may lie past the log's end: the sequencer resumes after
        // it, and the next log position follows the log's end and the slot's position.
        let decided = Version(writer.pipeline.decided_through()).max(stream.version(head)?);
        writer.sequencer.resume(decided);
        writer.next = next(head)?.max(next(stream.own_lsn(decided)?)?);
        if writer.pipeline.durable().cut() == state.transactions.cut() {
            writer.pipeline.durable_mut().rebase(state.transactions.head().clone())?;
        }
        writer.recovering = false;
        Ok(())
        }).await
    }

    pub(super) async fn commit_one(
        &mut self,
        writer_epoch: AppendAuthority,
        write: Append,
    ) -> Result<(Timestamp, Vec<Receipt>)> {
        self.commit_one_reserving(writer_epoch, write, 0).await
    }

    pub(super) async fn commit_one_reserving(
        &mut self,
        writer_epoch: AppendAuthority,
        write: Append,
        reserve: u64,
    ) -> Result<(Timestamp, Vec<Receipt>)> {
        Box::pin(async move {
        self.database.write_view().require_append_admitted(&write.entry)?;
        let authority = self.database.write_view().append_authority(writer_epoch.epoch)?;
        let Appended { upper, accepted, frame_digests, .. } = match authority.append(vec![write], reserve).await {
            Ok(appended) => appended,
            Err(error) => return Err(self.append_failed(error).await),
        };
        let receipts = self
            .publish_staged(writer_epoch, accepted, frame_digests)
            .await
            .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
        Ok((upper, receipts))
        }).await
    }

    /// Appends one ordered group of control records and applies it on read-back.
    pub(super) async fn commit_group(&mut self, writer_epoch: AppendAuthority, writes: Vec<Append>) -> Result<Vec<Receipt>> {
        Box::pin(async move {
        for write in &writes {
            self.database.write_view().require_append_admitted(&write.entry)?;
        }
        let authority = self.database.write_view().append_authority(writer_epoch.epoch)?;
        let Appended { accepted, frame_digests, .. } = match authority.append(writes, 0).await {
            Ok(appended) => appended,
            Err(error) => return Err(self.append_failed(error).await),
        };
        self.publish_staged(writer_epoch, accepted, frame_digests)
            .await
            .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))
        }).await
    }

    pub(super) fn withdraw_writer(&mut self) {
        if let Some(mut writer) = self.database.write_state.writer.take() {
            writer.pipeline.withdraw();
        }
    }
}

impl WriteView<'_> {
    pub fn write_features(&self) -> &'static [&'static str] {
        FEATURES
    }

    pub(super) fn new_pipeline(&self) -> Result<SpeculativeHead> {
        let state = self.database.state();
        let durable = state.transactions.clone();
        let mut pipeline = SpeculativeHead::new(durable, CAPACITY)?;
        pipeline.set_lineage_erasures(self.database.ledger_reads.current());
        Ok(pipeline)
    }

    /// Reserves unpublished room after receipt lookup and before assigning time.
    /// The reservation stays live until the batch applies.
    pub(super) fn admit(&self, request: &Transact) -> Result<Admission> {
        self.database.require_admitted(transact_kind(request))?;
        self.require_available_for_admission()?;
        self.reserve_unpublished(request.tables().iter(), request.admission_bytes()?)
    }

    fn admit_source(&self, step: &SourceStep) -> Result<Admission> {
        self.database.require_admitted(RequestKind::Source)?;
        self.require_available_for_admission()?;
        self.reserve_unpublished(step.tables(), step.admission_bytes()?)
    }

    fn admit_erasure(&self, request: &ErasureRequest) -> Result<Admission> {
        self.database.require_admitted(RequestKind::Erasure)?;
        self.require_available_for_admission()?;
        self.reserve_unpublished(std::iter::once(request.table()), erasure_admission_bytes(request)?)
    }

    fn reserve_unpublished<'a>(&self, tables: impl Iterator<Item = &'a TableRef>, bytes: u64) -> Result<Admission> {
        let head = self.database.durable_transactions().head();
        let max_l0 = tables.map(|table| head.catalog.l0_count(table)).max().unwrap_or(0);
        self.database.write_state.unpublished.admit(bytes, max_l0)
    }

    fn require_available_for_admission(&self) -> Result<()> {
        if self.database.seat.parking {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/parking",
                "The database is parking and admits no new batch"));
        }
        if self.database.seat.health.prefix().is_none() {
            return Err(no_writer());
        }
        Ok(())
    }

    pub(super) fn append_authority(&self, epoch: WriterEpoch) -> Result<Authority> {
        let writer_epoch = self.database.authority()?;
        if writer_epoch.epoch != epoch {
            return Err(no_writer());
        }
        let writer = self.database.write_state.writer.as_ref().ok_or_else(no_writer)?;
        Ok(Authority {
            db_log: self.database.db_log.clone(),
            row_deadline_store: self.database.options.domain_storage.row_deadline_store().cloned(),
            census_fence_reader: self.database.options.domain_storage.census_fence_reader().cloned(),
            memory: Arc::clone(&self.database.options.memory),
            due_reporter: self.database.options.due_reporter.clone(),
            writer_epoch,
            next: next(writer.acknowledged)?,
            stream: self.database.state().stream,
            budget: self.log_budget(),
        })
    }
}

impl Writes<'_> {
    pub(super) fn install_writer(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        let state = self.database.state();
        let sequencer = Sequencer::home(writer_epoch.epoch, state.stream.version(state.head)?);
        let next = next(state.head)?;
        let seat = self.database.db_log.seat().ok_or_else(no_writer)?;
        self.database.write_state.writer = Some(Speculation {
            writer_epoch,
            pipeline: self.database.write_view().new_pipeline()?,
            keeper_time: rtdb_log::KeeperTime::new(&seat.log),
            next,
            sequencer,
            acknowledged: self.database.state().head,
            recovering: false,
            flush_pressure: false,
        });
        Ok(())
    }

    pub async fn tx_status(&mut self, key: &[u8]) -> Result<Receipt> {
        self.tx_status_in(key, None).await
    }

    /// `TxStatus` for a receipt its request anchored at `anchor` (SHARD-v1 §7): a receipt lives at its anchor place,
    /// so across shards it is read where the shard owning that place answers a fresh read on it (§4), and at home, or
    /// at one shard, from home's state at the anchor's place. A receipt anchored at `Home` is read as
    /// [`Writes::tx_status`] reads it.
    pub async fn tx_status_at(&mut self, key: &[u8], anchor: rtdb_value::id::Place) -> Result<Receipt> {
        use rtdb_format::log_record::shard::ShardId;
        if anchor.is_home() {
            return self.tx_status(key).await;
        }
        let first = BTreeSet::from([TransactState::anchored_receipt_read_key(key, None, anchor)]);
        let owner = self.database.shard_reads()
            .map(|reads| (reads.placement.owner(anchor).shard, reads))
            .filter(|(shard, _)| *shard != ShardId::HOME);
        let receipt = match owner {
            Some((shard, reads)) => {
                let not_serving = || Anomaly::new(AnomalyCategory::Busy, super::shard::SHARD_INCOMPLETE,
                    "No writer of the shard owning the receipt's anchor place serves here").with_context("shard", shard.0.into());
                let reader = reads.readers.get(&shard).ok_or_else(not_serving)?;
                reader.fresh(None).await?;
                let head = reader.head().ok_or_else(not_serving)?;
                let memory = Arc::clone(&self.database.options.memory);
                let mut admission = Admission::read(&memory)?;
                let state = TransactState::new(head, memory);
                read_until(state.head(), &self.database.buffers, &mut admission, first,
                    |set| state.anchored_tx_status(set, key, None, anchor)).await?.0
            }
            None => {
                self.database.refresh().await?;
                self.database.write_view()
                    .durable_lookup(first, |state, set| state.anchored_tx_status(set, key, None, anchor)).await?.0
            }
        };
        Ok(receipt)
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
        self.database.refresh().await?;
        let receipt = self.database.write_view().current_tx_status(key, scope).await?;
        self.database.write_view().project_receipt(receipt, scope).await
    }

    pub(super) fn note_flush_pressure(&mut self) {
        if let Some(writer) = &mut self.database.write_state.writer
            && !std::mem::replace(&mut writer.flush_pressure, true)
        {
            self.database.applied.send_modify(|_| {});
            let notify = self.database.on_progress.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone();
            if let Some(notify) = notify { notify(); }
        }
    }

    /// Settles what the writer left pending and withdraws it. The control plane ends the writer epoch afterwards; this
    /// database appends nothing more under it.
    pub async fn shutdown_writer(&mut self) -> Result<()> {
        let result = self.settle_on_exit().await;
        self.database.seat.epoch = None;
        self.withdraw_writer();
        result
    }

    pub(super) async fn settle_on_exit(&mut self) -> Result<()> {
        if self.database.authority().is_err() { return Ok(()); }
        self.database.erasure_work().finish_owed_erasure().await
    }

    pub(super) async fn append_genesis(
        &mut self, writer_epoch: AppendAuthority, genesis: rtdb_tx::log_entry::GenesisAppend,
    ) -> Result<()> {
        let mut write = self.reserve_control(writer_epoch, Record::Beacon)?;
        write.genesis = Some(genesis);
        self.commit_one(writer_epoch, write).await.map(drop)
    }

    pub(super) async fn append_sections(
        &mut self, writer_epoch: AppendAuthority, sections: rtdb_history::Entry,
    ) -> Result<()> {
        let mut write = self.reserve_control(writer_epoch, Record::Beacon)?;
        write.entry.sections = sections;
        self.commit_one(writer_epoch, write).await.map(drop)
    }

    /// Appends a per-family [`rtdb_history::admission::SchemaAdmitted`] section for every family whose
    /// admitted schema differs from this build's write schema (Pass B §3.3, TB-25).
    pub(super) async fn admit_schemas(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        let inventory = rtdb_fold_persisted::catalog::roots::host_inventory();
        let Some(admission) = self.database.state().transactions.head().meta.admitted_schemas().admissions(&inventory)? else {
            return Ok(());
        };
        let sections = rtdb_history::Entry::new(vec![
            rtdb_format::schema::Framed::encode(&admission)?.into_untyped(),
        ])?;
        self.append_sections(writer_epoch, sections).await
    }

    pub(super) async fn append_control(&mut self, writer_epoch: AppendAuthority, record: Record) -> Result<()> {
        Box::pin(async move {
        let write = self.reserve_control(writer_epoch, record)?;
        self.commit_one(writer_epoch, write).await?;
        Ok(())
        }).await
    }

    pub(super) async fn append_restore(
        &mut self, writer_epoch: AppendAuthority, sections: rtdb_history::Entry,
    ) -> Result<Option<rtdb_log::frame_header::RestoredRecordOpening>> {
        Box::pin(async move {
            let mut write = self.reserve_control(writer_epoch, Record::Beacon)?;
            write.entry.sections = sections;
            self.database.write_view().require_append_admitted(&write.entry)?;
            let authority = self.database.write_view().append_authority(writer_epoch.epoch)?;
            let Appended { accepted, frame_digests, restore_opening, .. } = match authority.append(vec![write], 0).await {
                Ok(appended) => appended,
                Err(error) => return Err(self.append_failed(error).await),
            };
            self.publish_staged(writer_epoch, accepted, frame_digests)
                .await
                .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
            Ok(restore_opening)
        }).await
    }

    fn reserve_control(&mut self, writer_epoch: AppendAuthority, record: Record) -> Result<Append> {
        self.database.authority()?;
        // Refused before a position is reserved for it: a database of one stream writes no reserved shard record but
        // home's `Place`, which a split or a shard's failover appends, and the `Adopted` home appends when a shard
        // merges into it (SHARD-v1 §8, §9).
        if let Record::Shard(record) = &record
            && !matches!(record, ShardRecord::Place { .. } | ShardRecord::Adopted { .. })
        {
            return Err(record.unsupported());
        }
        let at = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?.reserve()?;
        Ok(Append {
            genesis: None,
            version: self.database.state().stream.version(at)?,
            at,
            admit_before: None,
            _admission: None,
            entry: Entry {
                epoch: writer_epoch.epoch,
                record,
                fork: None,
                sections: Default::default(),
                witnessed: Vec::new(),
                coordinates: Default::default(),
            },
        })
    }

    pub(super) fn mutation_failed(&mut self, error: SegmentLogError) -> Anomaly {
        if matches!(error, SegmentLogError::Fenced | SegmentLogError::Unauthorized | SegmentLogError::Ended { .. }) {
            self.database.seat.epoch = None;
        }
        if matches!(error, SegmentLogError::Fenced | SegmentLogError::Unauthorized | SegmentLogError::Ended { .. }
            | SegmentLogError::Conflict { .. } | SegmentLogError::Unavailable)
        {
            self.withdraw_writer();
        }
        super::segment_log_error(error)
    }

    /// Appends consecutive section entries as one acknowledged group and reports the position of the last.
    pub(super) async fn append_section_group(
        &mut self, writer_epoch: AppendAuthority, entries: Vec<rtdb_history::Entry>,
    ) -> Result<Lsn> {
        let mut writes = Vec::with_capacity(entries.len());
        for sections in entries {
            let mut write = self.reserve_control(writer_epoch, Record::Beacon)?;
            write.entry.sections = sections;
            writes.push(write);
        }
        let last = writes.last().map(|write| write.at).ok_or_else(no_writer)?;
        self.commit_group(writer_epoch, writes).await?;
        Ok(last)
    }

    /// Appends consecutive control records as one acknowledged group and reports the position of the last.
    pub(super) async fn append_group(&mut self, writer_epoch: AppendAuthority, records: Vec<Record>) -> Result<Lsn> {
        if let Some(Record::Shard(record)) = records.iter()
            .find(|record| matches!(record, Record::Shard(shard) if !matches!(shard, ShardRecord::Place { .. } | ShardRecord::Adopted { .. })))
        {
            return Err(record.unsupported());
        }
        let mut writes = Vec::with_capacity(records.len());
        for record in records {
            writes.push(self.reserve_control(writer_epoch, record)?);
        }
        let last = writes.last().map(|write| write.at).ok_or_else(no_writer)?;
        self.commit_group(writer_epoch, writes).await?;
        Ok(last)
    }
}

impl WriteView<'_> {
    /// A writer answers through its pipeline, which reports a key it is still deciding as pending.
    pub(crate) async fn current_tx_status(&self, key: &[u8], scope: Option<ScopedTransact<'_>>) -> Result<Receipt> {
        let namespace = scope.map(|scope| scope.receipt_namespace);
        let first = BTreeSet::from([TransactState::receipt_read_key(key, namespace)]);
        let writer = self.database.write_state.writer.as_ref().filter(|writer| !writer.recovering);
        Ok(self.durable_lookup(first, |state, set| match writer {
            Some(writer) => writer.pipeline.tx_status(set, key, namespace),
            None => state.tx_status(set, key, namespace),
        }).await?.0)
    }

    pub(super) async fn project_receipt(
        &self,
        receipt: Receipt,
        scope: Option<ScopedTransact<'_>>,
    ) -> Result<Receipt> {
        match scope {
            Some(scope) => project_scoped_receipt(
                self.database.durable_transactions().head(), &self.database.buffers, &self.database.options.memory, receipt, scope.labels,
            ).await,
            None => Ok(receipt),
        }
    }

    pub(super) fn log_budget(&self) -> LogBudget {
        let state = self.database.state();
        LogBudget {
            byte_limit: self.database.db_log.quota_bytes(),
            retained_bytes: state.retained_bytes(),
        }
    }

    /// The bytes written and not yet in a flushed root: the live set, the frozen set a flush is uploading included,
    /// and what admission reserved for batches still applying. The quantity admission counts against the unpublished
    /// budget.
    pub fn unflushed_bytes(&self) -> u64 {
        self.database.write_state.unpublished.unpublished()
    }
}

pub(super) fn into_tx_decision(decision: SpeculationDecision) -> Result<Decision> {
    match decision {
        SpeculationDecision::Answer(receipt) => Ok(Decision::Answer(receipt)),
        SpeculationDecision::NotYet { retry_after } => Ok(Decision::NotYet { retry_after }),
        SpeculationDecision::Append { position, record } => Ok(Decision::Append { position, record }),
        SpeculationDecision::NeedReads(keys) => Ok(Decision::NeedReads(keys)),
        SpeculationDecision::Publication(_) => Err(order_error("A transaction request produced a publication decision")),
    }
}

/// The append a decision plans. The entry carries the version the grant gave it (SHARD-v1 A17); its log position is
/// where the stream holds that version, which at N = 1 is the next one the writer reserved.
pub(super) fn plan(decision: Decision, writer_epoch: AppendAuthority, stream: FrameCoordinates) -> Result<Planned> {
    Ok(match decision {
        Decision::Answer(receipt) => Planned::Answer(receipt),
        Decision::NotYet { retry_after } => return Err(rtdb_tx::decide::window_pending(retry_after)),
        Decision::NeedReads(_) => return Err(order_error("A decision asked for reads after its read rounds ended")),
        Decision::Append { position, record } => Planned::Append(Append {
            genesis: None,
            version: Version(position),
            at: stream.own_lsn(Version(position))?,
            admit_before: None,
            _admission: None,
            entry: Entry {
                epoch: writer_epoch.epoch,
                record: Record::Beacon,
                fork: None,
                sections: tx_sections(record)?,
                witnessed: Vec::new(),
                coordinates: Default::default(),
            },
        }),
    })
}

/// Whether `write`'s append position holds the version its grant gave it on `stream`.
fn places_version(stream: FrameCoordinates, write: &Append) -> bool {
    stream.version(write.at).is_ok_and(|version| version == write.version)
}

fn reload_writer_fold(sections: &rtdb_history::Entry) -> bool {
    sections.section(<rtdb_history::lineage::Restored as rtdb_format::schema::Schema>::NAME).is_some()
        || sections.section(<rtdb_history::admission::SchemaAdmitted as rtdb_format::schema::Schema>::NAME).is_some()
        || sections.section(<rtdb_fold_persisted::sections::CensusRegisterEdit as rtdb_format::schema::Schema>::NAME).is_some()
        || sections.section(<rtdb_fold_persisted::sections::LineageMask as rtdb_format::schema::Schema>::NAME).is_some()
}

pub(super) fn tx_sections(payload: Bytes) -> Result<rtdb_history::Entry> {
    let TransactionRecord::Tx(_) = TransactionRecord::decode(&payload)?;
    rtdb_history::Entry::single(&rtdb_fold_persisted::sections::TxBatch {
        payload: payload.to_vec(),
        objects: Vec::new(),
    })
}

pub(super) fn receipt_for(receipts: Vec<Receipt>, position: u64, key: &[u8]) -> Result<Receipt> {
    receipts
        .into_iter()
        .find(|receipt| receipt.basis.position() == position && receipt.key == key)
        .ok_or_else(missing_receipt)
}

fn interrupted(error: Anomaly) -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Interrupted,
        error.code,
        "The write outcome is unknown. Recover it with TxStatus",
    )
}

pub(super) fn order_error(message: &str) -> Anomaly {
    Anomaly::fault("rtdb/transaction-order", message)
}

fn pipeline_closed() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb/write-pipeline-closed",
        "The database write pipeline is closed",
    )
}

/// The fold-metadata effect of a control record at `position` that changes no rows: a fork pin or its release, a
/// history pin or the history window.
fn control_effect(record: &Record, position: u64) -> Option<FoldMetaEffect> {
    match record {
        Record::Shard(ShardRecord::Place { places, shard, epoch }) => {
            Some(rtdb_fold_persisted::history::place_effect(places, *shard, *epoch, position))
        }
        _ => None,
    }
}

fn section_control_effects(sections: &rtdb_history::Entry, position: u64) -> Result<Vec<FoldMetaEffect>> {
    use rtdb_format::schema::Schema;
    let mut effects = Vec::new();
    for section in sections.sections() {
        match section.family() {
            rtdb_history::lineage::ForkPinned::NAME => {
                let pinned: rtdb_history::lineage::ForkPinned = section.decode()?;
                effects.push(FoldMetaEffect::ForkPinned {
                    child: pinned.child.0,
                    pin: PinnedRoot { at: pinned.at.0, root: pinned.root },
                });
            }
            rtdb_history::lineage::ForkReleased::NAME => {
                let released: rtdb_history::lineage::ForkReleased = section.decode()?;
                effects.push(FoldMetaEffect::ForkReleased { child: released.child.0 });
            }
            rtdb_history::lineage::ForkMaterialized::NAME => {
                let materialized: rtdb_history::lineage::ForkMaterialized = section.decode()?;
                effects.push(FoldMetaEffect::ForkMaterialized { at: materialized.at.0 });
            }
            rtdb_fold_persisted::sections::HistoryWindow::NAME => {
                let window: rtdb_fold_persisted::sections::HistoryWindow = section.decode()?;
                effects.push(FoldMetaEffect::SetHistoryWindow { micros: window.micros });
            }
            rtdb_fold_persisted::sections::HistoryPin::NAME => {
                let pin: rtdb_fold_persisted::sections::HistoryPin = section.decode()?;
                effects.push(FoldMetaEffect::Pin {
                    name: pin.name,
                    time: rtdb_value::timestamp::Timestamp(pin.time),
                    expires: rtdb_value::timestamp::Timestamp(pin.expires),
                    at: Some(pin.original_at.map_or(position, |at| at.0)),
                    after: pin.after.map(|after| after.0),
                });
            }
            rtdb_fold_persisted::sections::HistoryPinReleased::NAME => {
                let released: rtdb_fold_persisted::sections::HistoryPinReleased = section.decode()?;
                effects.push(FoldMetaEffect::ReleasePin { name: released.name });
            }
            _ => {}
        }
    }
    Ok(effects)
}


/// `receipt` as `labels` sees it: its basis counts the `rtdb$batches` rows at the receipt's exact cut that write a
/// label the scope reads.
async fn project_scoped_receipt(
    head: &rtdb_fold_persisted::head::HeadState, storage: &Arc<rtdb_unit_store::cache::BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>, mut receipt: Receipt,
    labels: &LabelScope,
) -> Result<Receipt> {
    let cut = rtdb_value::coord::TimedCut { basis: receipt.basis, system_time: receipt.system_time };
    let position = rtdb_fold_persisted::persisted::projected_basis(head, storage, memory, cut, labels).await?;
    receipt.basis = rtdb_value::coord::Cut::new(receipt.basis.database_id(), position);
    Ok(receipt)
}

/// The request kind a transaction is admitted as, read from its decoded operations and never from a client flag
/// (pass E §141: a suspension admits exactly [`RequestKind::Erasure`]). A typed submit is the erasure kind iff it has an
/// operation and every operation of either branch is an erase, and its condition adds nothing; a mixed submit, an erase
/// beside anything else, and every other transaction are [`RequestKind::Write`].
pub(super) fn transact_kind(request: &Transact) -> RequestKind {
    let Some((_, submit)) = request.adapter_submit() else { return RequestKind::Write };
    let erase_only = request.otherwise.is_empty()
        && submit.all_adds().next().is_none()
        && submit.all_ops().next().is_some()
        && submit.all_ops().all(|op| matches!(op, rtdb_tx::adapter_request::Op::Erase(_)));
    if erase_only { RequestKind::Erasure } else { RequestKind::Write }
}

/// The request kind a granted transaction's scope is checked as: the erasure kind only for a transaction that is
/// erasure by its own operations ([`transact_kind`]) under a grant that carries erase rights; every other granted
/// transaction is [`RequestKind::Write`], refused while the database is suspended. The epoch is checked either way.
pub(super) fn granted_kind(request: &Transact, erases: bool) -> RequestKind {
    match transact_kind(request) {
        RequestKind::Erasure if erases => RequestKind::Erasure,
        _ => RequestKind::Write,
    }
}

#[cfg(test)]
mod transact_kind_tests {
    use rtdb_tx::adapter_request::{self as adapter, Alternative, AssertionGroup, BoundedAdd, BoundedAddGroup, Condition, EraseUnits, Overflow};
    use rtdb_tx::typed::{filter::{Predicate, ValidSelect}, model::TableName};

    use super::*;

    fn table() -> TableName { TableName { schema: "public".into(), name: "notes".into() } }

    fn erase() -> adapter::Op {
        adapter::Op::Erase(EraseUnits { units: [b"subject".to_vec()].into(), permit: [7; 32], hold: None })
    }

    fn delete() -> adapter::Op {
        adapter::Op::Delete { table: table(), place: b"tenant".to_vec(), id: b"a".to_vec() }
    }

    fn add() -> BoundedAdd {
        BoundedAdd {
            table: table(), place: b"tenant".to_vec(), id: b"a".to_vec(), column: "n".into(),
            delta: 1, min: 0, max: 10, overflow: Overflow::Refuse,
        }
    }

    fn submit(ops: Vec<adapter::Op>, alternative: Option<Alternative>) -> Transact {
        Transact::adapter([4; 32], adapter::Submit {
            database_id: [1; 32], retry_key: vec![9; 16], guards: Vec::new(), ops, alternative, within: None,
        })
    }

    #[test]
    fn a_typed_submit_is_the_erasure_kind_iff_every_operation_of_either_branch_erases() {
        assert_eq!(transact_kind(&submit(vec![erase()], None)), RequestKind::Erasure, "an erase-only submit");
        assert_eq!(transact_kind(&submit(vec![erase(), erase()], None)), RequestKind::Erasure, "several erases");
        assert_eq!(transact_kind(&submit(vec![erase(), delete()], None)), RequestKind::Write, "an erase beside a delete is a write");
        assert_eq!(transact_kind(&submit(vec![delete(), erase()], None)), RequestKind::Write, "whatever the order");
        assert_eq!(transact_kind(&submit(vec![delete()], None)), RequestKind::Write, "a submit without an erase");
        assert_eq!(transact_kind(&submit(Vec::new(), None)), RequestKind::Write, "a submit with no operation erases nothing");
    }

    #[test]
    fn a_suspended_transaction_checks_both_operation_branches_and_the_condition() {
        let guarded = |on_false| Some(Alternative {
            condition: Condition::Guards(AssertionGroup::new(vec![adapter::Guard::Absent { predicate: Predicate {
                table: table(), places: [b"tenant".to_vec()].into(), families: Default::default(), valid: ValidSelect::All, filter: None,
            } }]).unwrap()),
            on_false,
        });
        assert_eq!(transact_kind(&submit(vec![erase()], guarded(vec![erase()]))), RequestKind::Erasure, "both branches erase");
        assert_eq!(transact_kind(&submit(vec![erase()], guarded(vec![delete()]))), RequestKind::Write, "the alternative writes");
        assert_eq!(transact_kind(&submit(vec![delete()], guarded(vec![erase()]))), RequestKind::Write, "the primary writes");
        let adds = Some(Alternative { condition: Condition::Adds(BoundedAddGroup::new(vec![add()]).unwrap()), on_false: vec![erase()] });
        assert_eq!(transact_kind(&submit(vec![erase()], adds)), RequestKind::Write, "a condition that adds writes");
    }

    #[test]
    fn a_granted_transaction_is_the_erasure_kind_only_when_it_erases_under_a_grant_that_erases() {
        assert_eq!(granted_kind(&submit(vec![erase()], None), true), RequestKind::Erasure, "an erase-only submit under erase rights");
        assert_eq!(granted_kind(&submit(vec![erase()], None), false), RequestKind::Write, "a grant without erase rights");
        assert_eq!(granted_kind(&submit(vec![erase(), delete()], None), true), RequestKind::Write, "a mixed submit");
        assert_eq!(granted_kind(&submit(vec![delete()], None), true), RequestKind::Write, "a write under erase rights");
        assert_eq!(granted_kind(&submit(Vec::new(), None), true), RequestKind::Write, "an empty submit");
    }

    #[test]
    fn a_transaction_that_is_not_one_typed_submit_is_a_write() {
        use rtdb_value::id::EntityId;
        use super::super::tests::{put, request, table as native_table};
        assert_eq!(transact_kind(&put(1, 1, "native")), RequestKind::Write);
        let native_erase = request(2, rtdb_tx::transact::Op::Erase {
            table: native_table(), ids: vec![EntityId::Integer(1)], permit_digest: None,
        });
        assert_eq!(transact_kind(&native_erase), RequestKind::Write, "a native erase goes through the erasure request");
    }
}

#[cfg(test)]
mod waiting_tests {
    use {rtdb_budget::kernel::{DatabaseId, ObjectName, Publication}, rtdb_value::coord::Version};

    use super::*;

    #[tokio::test]
    async fn row_retries_need_an_available_durable_prefix() {
        use crate::test_support::{Cell, DATABASE};
        use super::super::{seat::Health, tests::put};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.seat.health = Health::Unavailable(None);
        let claims = VerifiedClaims::default();
        let request = put(1, 1, "unavailable");

        let single = writer.writes().decide_one(&request, None, &claims).await;
        assert!(matches!(single, Err(error) if error.code == "rtdb/no-writer"));
        let group = writer.writes().decide_group(&[request, put(2, 2, "unavailable")], &claims).await;
        assert_eq!(group.len(), 2);
        assert!(group.into_iter().all(|result| matches!(result, Err(error) if error.code == "rtdb/no-writer")));
    }

    #[tokio::test]
    async fn a_durable_row_retry_is_answered_before_parking_refuses_admission() {
        use crate::test_support::{Cell, DATABASE};
        use super::super::tests::put;

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let request = put(1, 1, "original");
        let original = writer.apply_transaction(&request).await.unwrap();
        let before = writer.db_log.head().await.unwrap();
        writer.seat.parking = true;

        let retry = writer.apply_transaction(&request).await.unwrap();
        assert_eq!(retry, Receipt { replayed: true, ..original });

        let claims = VerifiedClaims::default();
        let mut decisions = writer.writes().decide_group(&[put(1, 2, "changed"), put(2, 2, "new")], &claims).await.into_iter();
        assert!(matches!(decisions.next(), Some(Err(error)) if error.code == "rtdb/idempotency-key"));
        assert!(matches!(decisions.next(), Some(Err(error)) if error.code == "rtdb/parking"));
        assert_eq!(writer.db_log.head().await.unwrap(), before);
    }

    #[tokio::test]
    async fn a_retry_and_conflicting_body_wait_for_the_original_receipt() {
        use crate::test_support::{Cell, DATABASE};
        use super::super::tests::put;

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let work = |request| {
            let (reply, answer) = oneshot::channel();
            (Work { request, scope: None, claims: VerifiedClaims::default(), reply }, answer)
        };
        let (original, mut original_answer) = work(put(1, 1, "original"));
        let (retry, mut retry_answer) = work(put(1, 1, "original"));
        let (changed, mut changed_answer) = work(put(1, 2, "changed"));
        let mut staged = VecDeque::new();
        let mut joined = JoinedRetries::default();

        stage_batch(&mut writer, &mut staged, &mut joined, vec![original, retry, changed]).await;
        assert_eq!(staged.len(), 1);
        assert!(matches!(original_answer.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        assert!(matches!(retry_answer.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        assert!(matches!(changed_answer.try_recv(), Err(oneshot::error::TryRecvError::Empty)));

        let Staged { work, write, .. } = staged.pop_front().unwrap();
        let authority = writer.write_view().append_authority(write.entry.epoch).unwrap();
        let Appended { accepted, frame_digests, .. } = authority.append(vec![write], 0).await.ok().unwrap();
        let receipts = writer.writes().publish_staged(authority.writer_epoch, accepted, frame_digests).await.unwrap();
        let [receipt]: [Receipt; 1] = receipts.try_into().unwrap();
        joined.answer(&writer, work, Ok(receipt)).await;

        let original = original_answer.await.unwrap().unwrap();
        let retry = retry_answer.await.unwrap().unwrap();
        assert_eq!(retry, Receipt { replayed: true, ..original });
        assert_eq!(changed_answer.await.unwrap().unwrap_err().code, "rtdb/idempotency-key");
    }

    fn record(inputs: u64, absorbs_erase: Option<Version>) -> Box<PublishRecord> {
        let publication = Publication {
            table_oid: 1,
            base: rtdb_value::coord::Lsn(1),
            inputs: (0..inputs).map(|seq| ObjectName { database_id: DatabaseId([1; 32]), seq }).collect(),
            tail: None,
            outputs: Vec::new(),
            drop_markers_below: None,
            absorbs_erase, horizon: None,
        };
        Box::new(PublishRecord::new(&publication, Vec::new()).unwrap())
    }

    fn offer(waiting: &mut Waiting, record: Box<PublishRecord>, deadline: Option<Timestamp>) {
        offer_rewrite(waiting, record, deadline, None);
    }

    fn offer_rewrite(waiting: &mut Waiting, record: Box<PublishRecord>, deadline: Option<Timestamp>, rewrite: Option<CapRewrite>) {
        let class = DerivedClass::of(&record, |_| deadline.ok_or_else(|| Anomaly::fault("test/unknown-deadline", "unknown")), rewrite);
        assert!(waiting.offer(class, Box::new(PublicationRequest::new(*record, rtdb_fold_core::erasure::LedgerMark::empty())), oneshot::channel().0).is_ok());
    }

    #[tokio::test]
    async fn a_planned_entry_carries_its_grants_version_and_the_append_checks_its_position_holds_it() {
        use crate::test_support::{Cell, DATABASE};
        use super::super::tests::put;

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let Planned::Append(sample) = writer.writes().decide_one(&put(1, 1, "planned"), None, &VerifiedClaims::default()).await.unwrap()
        else { panic!("decide_one plans an append") };
        let batch = sample.entry.sections
            .decode_section::<rtdb_fold_persisted::sections::TxBatch>()
            .unwrap()
            .expect("expected TxBatch section");
        let epoch = AppendAuthority { epoch: rtdb_value::coord::WriterEpoch(4) };
        let record = Bytes::from(batch.payload);
        for offset in [0, 9] {
            let stream = FrameCoordinates::aligned_at(Lsn(7), Version(7 + offset)).unwrap();
            let Planned::Append(write) = plan(Decision::Append { position: 7 + offset, record: record.clone() }, epoch, stream).unwrap()
            else { panic!("an append decision plans an append") };
            assert_eq!(write.version, Version(7 + offset));
            assert_eq!(write.at, Lsn(7), "at N = 1 the position is the stream's position of the version");
            assert!(places_version(stream, &write));
            let moved = Append { at: Lsn(8), ..write };
            assert!(!places_version(stream, &moved), "a position that holds another version is refused at append");
        }
    }

    #[test]
    fn an_erasure_rewrite_is_admitted_before_a_compaction_that_waited_longer() {
        let mut waiting = Waiting::default();
        offer(&mut waiting, record(2, None), None);
        offer(&mut waiting, record(0, Some(Version(1))), Some(Timestamp(10)));
        let classes = waiting.drain().into_iter().map(|(class, ..)| class).collect::<Vec<_>>();
        assert_eq!(classes, [DerivedClass::Erasure { deadline: Timestamp(10) }, DerivedClass::Compaction]);
        assert!(waiting.drain().is_empty(), "one gap admits every waiting publication");
    }

    #[test]
    fn the_erasure_rewrite_with_the_earlier_deadline_is_admitted_first_whatever_the_arrival_order() {
        let mut waiting = Waiting::default();
        offer(&mut waiting, record(0, Some(Version(1))), Some(Timestamp(20)));
        offer(&mut waiting, record(0, Some(Version(2))), Some(Timestamp(10)));
        offer(&mut waiting, record(0, Some(Version(3))), None);
        offer(&mut waiting, record(0, Some(Version(4))), Some(Timestamp(10)));
        let admitted = waiting.drain().into_iter()
            .map(|(class, derived, _)| (class, derived.record.publication().absorbs_erase))
            .collect::<Vec<_>>();
        assert_eq!(admitted, [
            (DerivedClass::Erasure { deadline: Timestamp::MIN }, Some(Version(3))),
            (DerivedClass::Erasure { deadline: Timestamp(10) }, Some(Version(2))),
            (DerivedClass::Erasure { deadline: Timestamp(10) }, Some(Version(4))),
            (DerivedClass::Erasure { deadline: Timestamp(20) }, Some(Version(1))),
        ], "an unknown deadline is due now, then earliest deadline first, arrival order within a tie");
    }

    #[test]
    fn a_horizon_rewrite_is_admitted_after_a_compaction() {
        let mut waiting = Waiting::default();
        let expired = Publication { horizon: Some(Timestamp(5)), ..record(1, None).publication().clone() };
        offer(&mut waiting, Box::new(PublishRecord::new(&expired, Vec::new()).unwrap()), None);
        offer(&mut waiting, record(2, None), None);
        let classes = waiting.drain().into_iter().map(|(class, ..)| class).collect::<Vec<_>>();
        assert_eq!(classes, [DerivedClass::Compaction, DerivedClass::Horizon]);
    }

    #[test]
    fn an_indexed_tables_cap_rewrite_is_admitted_after_erasures_and_before_compactions_and_an_unindexed_one_last() {
        let mut waiting = Waiting::default();
        offer_rewrite(&mut waiting, record(1, None), None, Some(CapRewrite::Unindexed));
        offer(&mut waiting, record(2, None), None);
        let expired = Publication { horizon: Some(Timestamp(5)), ..record(1, None).publication().clone() };
        offer(&mut waiting, Box::new(PublishRecord::new(&expired, Vec::new()).unwrap()), None);
        offer_rewrite(&mut waiting, record(1, None), None, Some(CapRewrite::Indexed));
        offer(&mut waiting, record(0, Some(Version(1))), Some(Timestamp(10)));
        let classes = waiting.drain().into_iter().map(|(class, ..)| class).collect::<Vec<_>>();
        assert_eq!(classes, [
            DerivedClass::Erasure { deadline: Timestamp(10) }, DerivedClass::RestoreIndexes,
            DerivedClass::Compaction, DerivedClass::Horizon, DerivedClass::Materialize,
        ]);
    }

    #[test]
    fn a_full_slot_hands_the_publication_back() {
        let mut waiting = Waiting::default();
        for _ in 0..WAITING_CAPACITY {
            offer(&mut waiting, record(2, None), None);
        }
        assert!(waiting.offer(DerivedClass::Compaction, Box::new(PublicationRequest::new(*record(2, None), rtdb_fold_core::erasure::LedgerMark::empty())), oneshot::channel().0).is_err());
    }
}

/// An append a keeper answered as equivocation: the writer's seal and one it holds of the same key cannot lie on one
/// history, so a writer bug or a second process signing with the segment's key signed one of them, which signals key
/// compromise. Paged, counted in `rtdb_writer_equivocated_total`, and never retried: the writer is withdrawn. The write's
/// outcome is unknown and the database enters quarantine pending operator review.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct WriterEquivocation {
    pub(crate) database: uuid::Uuid,
    /// The keeper's seal, where it verified under the segment's key.
    pub(crate) held: Option<logkeeper_contract::BatchSeal>,
    pub(crate) sent: logkeeper_contract::BatchSeal,
}

impl WriterEquivocation {
    /// Counts and logs the incident with both seals, and answers the anomaly the write fails with.
    pub(crate) fn raise(&self) -> Anomaly {
        self.database.options.domain_storage.incidents().record_writer_equivocated();
        let seal = |seal: &logkeeper_contract::BatchSeal| {
            let mut bytes = Vec::new();
            seal.put(&mut bytes);
            bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>()
        };
        tracing::error!(target: "rtdb::incident", database = %self.database, code = rtdb_log::WRITER_EQUIVOCATED,
            held = ?self.held.as_ref().map(seal), sent = %seal(&self.sent), unverified_after = self.sent.previous_last.0,
            "Possible key compromise: a keeper answered this writer's append as equivocation, a writer bug or a second process signing with the segment's key; history after position {} is unverified",
            self.sent.previous_last.0);
        Anomaly::new(AnomalyCategory::Interrupted, rtdb_log::WRITER_EQUIVOCATED,
            format!("Writer equivocation incident, possible key compromise; the write outcome is unknown: {self:?}"))
    }
}
