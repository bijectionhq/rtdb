mod ports;
mod row_deadlines;

use super::shard::{ShardReply, ShardRequest};

use rtdb_tx::transaction_api::{PHYSICAL_ERASURE, ROW_CUSTODY, TIMED_TRANSACT, TRANSACT_REQUIRES};
use rtdb_tx::transaction_api::workload::{Authority as WorkloadAuthority, Family as WorkloadFamily, denied as workload_denied};
use rtdb_store::hold::{StoreVersionHoldKey, StoreVersionHoldReply, StoreVersionHoldRequest, StoreWatchReceiver};
use rtdb_log::no_writer;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::Future,
    pin::Pin,
    sync::Arc,
};

use bytes::Bytes;
use sha2::{Digest, Sha256};
use logkeeper_contract::Lsn;
use rtdb_log::SegmentLogError;
use rtdb_store::directory::{Cell, Db, Registers};
use rtdb_value::coord::WriterEpoch;
use rtdb_unit_store::crypt::tokens::{TokenAuthority, VerifiedClaims};
use rtdb_format::{PublishRecord, log_record::{Record, shard::ShardRecord}};
use rtdb_tx::transact::{COUNT_RANGE_CONSTRAINT, ClosureRoute, Decision, Effect, Frame, GROUPED_COUNT_CONSTRAINT, LINEARIZABLE, RELATIVE_VALID_TIME, Receipt, ScopedTransact, Terminal, Transact, Lookup, TransactPipeline, TransactState, TransactionRecord, TxKey, prepare_custody, read_until, workload};
use rtdb_reclaim::erase::settlement::Erasure;
use rtdb_fold_persisted::{PartitionValue, head::HeadState};
use rtdb_fold_persisted::artefact_contracts::{ArtefactBuilder, ArtefactSource};
use rtdb_store::read::KeyRange;
use rtdb_fold_persisted::table_catalog::{Admission, Decision as CatalogDecision, UnpublishedBudget};
use rtdb_fold_persisted::meta::{FoldMetaView, FoldMetaEffect, PinnedRoot};
use rtdb_format::source::{SourceBinding, SourceCursor};
use rtdb_store::writer::{StoreWriterClaim, StoreWriterHandoff};
use rtdb_maintenance::{CapRewrite, available_artefact_jobs};
use rtdb_fold_persisted::persisted::{ReadKey, ReadSet, prefetch};
use rtdb_unit_store::cache::BufferPool;
use logkeeper_contract::Lsn as LogPosition;
use rtdb_observe::diagnostic_trace;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result, WRITER_QUARANTINED}, id::TableRef, timestamp::Timestamp, coord::Version, coord::Cut as Basis},
    rtdb_budget::{memory::MemoryReservation, kernel::LabelScope},
    rtdb_log::selection::At,
    rtdb_keys::claims::ClaimVerifier,
};
use tokio::{
    sync::{mpsc, oneshot, watch},
};

use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

use rtdb_tx::replay::StreamMap;
use crate::acknowledged::{self, Acknowledged};
use rtdb_log::segment_log::retained_charge;

use rtdb_tx::log_entry::RecordLog;
use rtdb_tx::request::{SourceRetry, SourceStep};

use super::flush::UploadedCut;
use rtdb_tx::external_source::{IngestBatch, IngestPort, Ingested, SourceStart};
use super::{
    Entry, LogAppend, LogBudget, AppendAuthority, MultiDatabase, Parked, Role, StoreReadTurn,
    SegmentLog, Speculation, Uuid, missing_receipt, next,
    sequencer::{GrantRequest, Sequencer},
    store_hold::StoreReadPoint,
    envelope, erasure_pending, obligation_sink, terminal_outcome,
};

const CAPACITY: usize = 64;
pub(super) const FEATURES: &[&str] = &[LINEARIZABLE, TIMED_TRANSACT, TRANSACT_REQUIRES, RELATIVE_VALID_TIME, PHYSICAL_ERASURE, COUNT_RANGE_CONSTRAINT, GROUPED_COUNT_CONSTRAINT, "row-visibility",
    rtdb_tx::transaction_api::RANKED_INDEX_DECLARATIONS];
pub(super) const CUSTODY_FEATURES: &[&str] = &[
    LINEARIZABLE, TIMED_TRANSACT, TRANSACT_REQUIRES, RELATIVE_VALID_TIME, PHYSICAL_ERASURE,
    COUNT_RANGE_CONSTRAINT, GROUPED_COUNT_CONSTRAINT, "row-visibility",
    rtdb_tx::transaction_api::RANKED_INDEX_DECLARATIONS, ROW_CUSTODY,
];
pub(super) const SCOPED_FEATURES: &[&str] = &[LINEARIZABLE, TIMED_TRANSACT, TRANSACT_REQUIRES, PHYSICAL_ERASURE, "row-visibility"];
pub(super) const MANAGED_APPOINTMENT_FEATURES: &[&str] = &[TIMED_TRANSACT, TRANSACT_REQUIRES, RELATIVE_VALID_TIME];
type Reply<T> = oneshot::Sender<Result<T>>;

/// One step of the Store closure scan.
enum ScanStep {
    /// A page of the route was appended.
    Appended,
    /// The route's next page waits for a later write, or for the writer's in-flight work to settle.
    Stalled(ClosureRoute),
    /// No route is owed, or no Store writer is claimed to scan under.
    Idle,
}

enum Command {
    Transact(Work),
    ServingSubmit { request: Box<Transact>, epoch: u64, expiry: Timestamp, reply: Reply<Receipt> },
    Funded {
        transaction: Transact,
        scope: Option<Scope>,
        owner: [u8; 32],
        command: rtdb_tx::transact::FundingCommand,
        managed: Option<Box<workload::ManagedAppointment>>,
        reply: Reply<Receipt>,
    },
    Workload(Box<workload::Request>, Reply<workload::Reply>),
    ScanStoreClosure(Reply<bool>),
    Ordered(Operation),
    AfterCut(Operation),
    Shutdown(Reply<()>),
    FenceForMove(Reply<Lsn>),
    PublishStorePurgeFloor {
        since: Basis,
        keep_from: u64,
        retention_micros: i64,
        reads: Vec<KeyRange>,
        writer: Option<StoreWriterClaim>,
        request_memory: Arc<MemoryReservation>,
        reply: Reply<()>,
    },
    StoreVersionHold {
        reader: [u8; 32],
        request: StoreVersionHoldRequest,
        reply: Reply<StoreVersionHoldReply>,
    },
    EnterHeldStoreRead {
        point: StoreReadPoint,
        reader: [u8; 32],
        hold: StoreVersionHoldKey,
        receiver: StoreWatchReceiver,
        reply: Reply<StoreReadTurn>,
    },
    Flush(Reply<Option<LogPosition>>),
    Park(Reply<Parked>),
    AdapterSubmit {
        epoch: u64,
        principal: [u8; 32],
        submit: Box<rtdb_tx::adapter_request::Submit>,
        seal: rtdb_tx::adapter_request::SubmitSeal,
        grant_expiry: Option<Timestamp>,
        reply: Reply<(Receipt, Option<rtdb_log::writer_seal::WriterSeal>)>,
    },
    TimedStore(Box<super::TimedStoreAppend>, Reply<super::TimedStoreReceipt>),
    BindSource {
        retry_key: Vec<u8>,
        binding: Box<SourceBinding>,
        cursor: Option<SourceCursor>,
        reply: Reply<Receipt>,
    },
    UnbindSource { retry_key: Vec<u8>, reply: Reply<Receipt> },
    RestartSource { bound_at: u64, snapshot_until: Option<SourceCursor>, reply: Reply<SourceStart> },
    Ingest(Box<IngestBatch>, Reply<Ingested>),
    PublishDerived(Box<Derived>, Reply<CatalogDecision>),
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
    Granted { epoch: u64, expiry: Timestamp },
}

impl<'a> TransactionOrder<'a> {
    fn scope(self) -> Option<ScopedTransact<'a>> {
        match self {
            Self::Scoped(scope) => Some(scope),
            Self::Local | Self::Granted { .. } => None,
        }
    }
}

impl MultiDatabase {
    /// Applies a transaction inside an operation that already owns this database.
    pub async fn apply_transaction(&mut self, request: &Transact) -> Result<Receipt> {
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

        let revoked = obligation_sink::revoked_groups(request);
        if !revoked.is_empty() {
            // A retry also owes the durable record of the key destroy.
            let owed = self.erasure().owe_committed_revocations(&revoked).await;
            if let Err(error) = self.erasure_work().revoke_custody_keys().await {
                tracing::warn!(db_id = %self.options.database, %error, "A revoked custody group's key was not destroyed yet");
            }
            self.erasure().arm_obligations().await;
            owed?;
        }
        self.write_view().project_receipt(receipt, order.scope()).await
    }

    async fn require_transaction_order(&self, order: TransactionOrder<'_>) -> Result<()> {
        if let TransactionOrder::Granted { epoch, expiry } = order {
            self.require_scope(epoch).await?;
            if (self.clock)() >= expiry {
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
        self.refresh().await?;
        self.require_transaction_order(order).await?;
        let scope = order.scope();
        if request.uses_erasure() {
            self.erasure_work().finish_pending_erasure().await?;
        }
        let claims = self
            .custody
            .tokens()
            .verify_claims_in(request.claims(), scope.map(|scope| scope.labels))
            .await;
        let planned = match self.writes().decide_one(request, scope, &claims).await {
            Err(error) if error.code == rtdb_fold_persisted::meta::UNIT_UNREADABLE => {
                self.erasure_work().follow_successors().await?;
                // A key an ancestor's erase or revocation removed while this writer's read of its mark was leased.
                self.erasure_work().refresh_ledgers_now().await?;
                self.writes().decide_one(request, scope, &claims).await?
            }
            planned => planned?,
        };
        if let Err(error) = self.require_transaction_order(order).await {
            return Err(match planned {
                Planned::Answer(_) => error,
                Planned::Append(_) => self.writes().begin_write_recovery(AttemptError::BeforeAppend(error)),
            });
        }
        let write = match planned {
            Planned::Answer(receipt) => return self.erasure_work().complete_erase_receipt(receipt, scope).await,
            Planned::Append(write) => write,
        };
        let writer_epoch = self.authority()?;
        let original = write.at;
        let (upper, receipts) = self.writes().commit_one(writer_epoch, write).await?;
        if request.uses_erasure() {
            self.erasure().write_owed_ledger_entry(self.state().stream.version(original)?.0).await?;
            // A cut older than the erase hides its rows only through the ledger, so its reads take the entry before
            // the erase is acknowledged.
            self.erasure_work().refresh_ledgers().await?;
            self.publish_exact_mirror();
        }
        if request.window.before.is_none() {
            let receipt = receipt_for(receipts, self.state().stream.version(original)?.0, &request.key)?;
            return self.erasure_work().complete_erase_receipt(receipt, scope).await;
        }
        let (terminal, _) = self.writes()
            .decide_terminal(writer_epoch, original, upper)
            .map_err(|error| self.writes().begin_write_recovery(AttemptError::Local(error)))?;
        let position = terminal.at;
        let (_, receipts) = self.writes().commit_one(writer_epoch, terminal).await?;
        let receipt = receipt_for(receipts, self.state().stream.version(position)?.0, &request.key)?;
        self.erasure_work().complete_erase_receipt(receipt, scope).await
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
        !self.request.uses_erasure() && obligation_sink::revoked_groups(&self.request).is_empty() && !self.request.validates_only()
    }

    fn timed(&self) -> bool {
        self.request.window.before.is_some()
    }
}

type OperationFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
type Operation = Box<dyn for<'a> FnOnce(&'a mut MultiDatabase, &'a Observations) -> OperationFuture<'a, ()> + Send>;

pub struct WriterHandle {
    input: mpsc::Sender<Command>,
    control: mpsc::Sender<Control>,
    _task: AbortOnDropHandle<()>,
    tokens: TokenAuthority,
    fresh: Option<rtdb_log::FreshProbe>,
    status: watch::Receiver<WriterStatus>,
    applied: rtdb_log::AppliedWatch,
    witnessed: Arc<rtdb_log::WitnessedTime>,
    /// Whether the database is configured with more than one shard (`MultiOptions::shards`): only then does a read ask
    /// the pipeline for its shard runtime's read side.
    sharded: bool,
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
    pub revocation_owed: bool,
}

impl WriterStatus {
    fn of(database: &MultiDatabase) -> Self {
        let seat = database.seat_status();
        Self {
            role: database.role(),
            failure: database.require_locally_clear().err(),
            retained_log_bytes: database.retained_log_bytes().unwrap_or_default(),
            unflushed_bytes: database.write_view().unflushed_bytes(),
            needs_reseal: seat.needs_reseal(),
            roll_due: seat.roll_due(),
            handed_off: seat.handed_off(),
            revocation_owed: database.erasure().revocation_owed(),
        }
    }
}

struct Observations(watch::Sender<WriterStatus>);

impl Observations {
    fn publish(&self, database: &MultiDatabase) {
        self.0.send_replace(WriterStatus::of(database));
    }
}

impl WriterHandle {
    pub fn status(&self) -> WriterStatus { self.status.borrow().clone() }

    pub fn watch_applied(&self) -> rtdb_log::AppliedWatch {
        let mut applied = self.applied.clone();
        applied.mark_seen();
        applied
    }

    pub fn witness_beacon_due(&self, beta: std::time::Duration) -> bool {
        matches!(self.status().role, Role::Writer(_)) && self.witnessed.beacon_due(beta)
    }

    pub async fn job_root(&self) -> Option<rtdb_maintenance::jobs::JobRoot> {
        self.ordered(|database| Box::pin(async move {
            database.observe_reader_leases().await;
            Ok(database.flush_read().job_root())
        })).await.ok().flatten()
    }

    pub async fn store_version_hold(
        &self, reader: [u8; 32], request: StoreVersionHoldRequest,
    ) -> Result<StoreVersionHoldReply> {
        self.request(|reply| Command::StoreVersionHold { reader, request, reply }).await
    }

    pub async fn enter_held_store_watch(
        &self, after: Basis, reader: [u8; 32], hold: StoreVersionHoldKey, receiver: StoreWatchReceiver,
    ) -> Result<StoreReadTurn> {
        self.enter_held_store_turn(StoreReadPoint::Watch(after), reader, hold, receiver).await
    }

    pub async fn enter_held_store_read(
        &self, at: At, retention_window: bool, reader: [u8; 32], hold: StoreVersionHoldKey, receiver: StoreWatchReceiver,
    ) -> Result<StoreReadTurn> {
        let point = if retention_window { StoreReadPoint::ReadWindow(at) } else { StoreReadPoint::Read(at) };
        self.enter_held_store_turn(point, reader, hold, receiver).await
    }

    async fn enter_held_store_turn(
        &self, point: StoreReadPoint, reader: [u8; 32], hold: StoreVersionHoldKey, receiver: StoreWatchReceiver,
    ) -> Result<StoreReadTurn> {
        self.request(|reply| Command::EnterHeldStoreRead { point, reader, hold, receiver, reply }).await
    }

    /// Keeps an admitted publication in the writer's queue after the caller drops its reply.
    pub async fn publish_store_purge_floor(
        &self, since: Basis, keep_from: u64, retention_micros: i64, reads: Vec<KeyRange>, writer: Option<StoreWriterClaim>,
        request_memory: Arc<MemoryReservation>,
    ) -> Result<()> {
        self.request(|reply| Command::PublishStorePurgeFloor { since, keep_from, retention_micros, reads, writer, request_memory, reply }).await
    }

    /// Runs a flush cut between ordered writes if policy calls for one, and reports the position of its `RootPublish`.
    pub async fn flush(&self) -> Result<Option<LogPosition>> {
        self.request(Command::Flush).await
    }

    /// Parks the database between ordered writes.
    pub async fn park(&self) -> Result<Parked> {
        self.request(Command::Park).await
    }

    /// Resolves an adapter submission on the writer even if the caller drops the reply.
    /// An applied submit ends its own batch and keeps its original seal before replying.
    /// An Exact request returns the kept seal.
    pub async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_tx::adapter_request::Submit, seal: rtdb_tx::adapter_request::SubmitSeal, grant_expiry: Option<Timestamp>,
    ) -> Result<(Receipt, Option<rtdb_log::writer_seal::WriterSeal>)> {
        self.request(|reply| Command::AdapterSubmit { epoch, principal, submit: Box::new(submit), seal, grant_expiry, reply }).await
    }

    /// Orders a Kernel authorization and its timed Store effect between writes, admitted by signed time.
    pub async fn append_timed_store(&self, request: super::TimedStoreAppend) -> Result<super::TimedStoreReceipt> {
        self.request(|reply| Command::TimedStore(Box::new(request), reply)).await
    }

    /// Binds the database's external source between ordered writes.
    pub async fn bind_source(
        &self, retry_key: Vec<u8>, binding: SourceBinding, cursor: Option<SourceCursor>,
    ) -> Result<Receipt> {
        self.request(|reply| Command::BindSource { retry_key, binding: Box::new(binding), cursor, reply }).await
    }

    /// Stops the database's external source between ordered writes.
    pub async fn unbind_source(&self, retry_key: Vec<u8>) -> Result<Receipt> {
        self.request(|reply| Command::UnbindSource { retry_key, reply }).await
    }

    pub fn new(database: MultiDatabase) -> Self {
        let tokens = database.token_authority();
        let fresh = database.seat_status().fresh_probe();
        let applied = database.watch_applied();
        let witnessed = Arc::clone(&database.seat.witnessed);
        let sharded = database.options.shards.get() > 1;
        let (input, receive) = mpsc::channel(CAPACITY);
        let (control, controls) = mpsc::channel(1);
        let (observations, status) = watch::channel(WriterStatus::of(&database));
        let writer = Writer { database, status: Observations(observations), input: receive, controls };
        let task = tokio::spawn(writer.run());
        Self { input, control, _task: AbortOnDropHandle::new(task), tokens, fresh, status, applied, witnessed, sharded }
    }

    /// The read side of the database's shard runtime (SHARD-v1 §4), taken between two of its requests: `None` for a
    /// database of one shard, without a hop through the pipeline, and while no runtime runs.
    pub async fn shard_reads(&self) -> Result<Option<super::shard::ShardReads>> {
        if !self.sharded {
            return Ok(None);
        }
        self.ordered(|database| Box::pin(async move { Ok(database.shard_reads()) })).await
    }

    pub async fn transact(&self, request: Transact) -> Result<Receipt> {
        self.submit(request, None).await
    }

    pub async fn transact_at_epoch(&self, request: Transact, epoch: u64, expiry: Timestamp) -> Result<Receipt> {
        self.request(|reply| Command::ServingSubmit { request: Box::new(request), epoch, expiry, reply }).await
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
            .send(Command::Transact(Work {
                request,
                scope,
                claims,
                reply,
            }))
            .await
            .map_err(|_| pipeline_closed())?;
        result.await.map_err(|_| pipeline_closed())?
    }

    pub async fn workload(&self, request: workload::Request) -> Result<workload::Reply> {
        self.request(|reply| Command::Workload(Box::new(request), reply)).await
    }

    pub async fn transact_funded(
        &self, transaction: Transact, scope: Option<(LabelScope, [u8; 32])>, owner: [u8; 32],
        command: rtdb_tx::transact::FundingCommand,
    ) -> Result<Receipt> {
        let scope = scope.map(|(labels, namespace)| Scope { labels, namespace });
        self.request(|reply| Command::Funded { transaction, scope, owner, command, managed: None, reply }).await
    }

    pub async fn transact_managed_appointment(
        &self, transaction: Transact, appointment: workload::ManagedAppointment,
        command: rtdb_tx::transact::AppointmentCommand,
    ) -> Result<Receipt> {
        self.request(|reply| Command::Funded {
            transaction, scope: None, owner: appointment.namespace(),
            command: rtdb_tx::transact::FundingCommand::Appointment(command),
            managed: Some(Box::new(appointment)), reply,
        }).await
    }

    /// Advances the Store closure scan by a step that progresses, past routes that cannot yet
    /// ([`Writes::advance_store_closure`]); answers whether one did. The writer tick drives it.
    pub async fn scan_store_closure(&self) -> Result<bool> {
        self.request(Command::ScanStoreClosure).await
    }

    /// Admits a linearizable read under the seal: its fresh round is shared with every concurrent read and runs
    /// outside the command queue; the cut it returns is then confirmed between commit groups, and the read returns
    /// only once the database covers every commit (`SeatLifecycle::confirm_cut`). Answers the cut the round answered
    /// at, which the read is at or above ([`rtdb_log::FreshCut::position`]).
    pub async fn confirm_read(&self) -> Result<rtdb_log::FreshCut> {
        let cut = self.fresh_cut().await?;
        self.ordered(move |database| Box::pin(async move {
            database.seat_lifecycle().confirm_cut(cut).await.map(drop)
        })).await?;
        Ok(cut)
    }

    /// The cut of a fresh round sent after this call (`FreshProbe::cut`).
    async fn fresh_cut(&self) -> Result<rtdb_log::FreshCut> {
        self.fresh.as_ref().ok_or_else(super::fresh::unprobed)?.cut().await
    }

    /// The applied head, under the same settled append boundary that the log confirms.
    pub async fn confirmed_head(&self) -> Result<HeadState> {
        Ok(self.planned_head().await?.0)
    }

    /// The confirmed head, and a publisher of what is built over it, planned against the chain's ledgers as the head's
    /// masks hold them.
    pub async fn planned_head(&self) -> Result<(HeadState, PlannedPublisher<'_>)> {
        let cut = self.fresh_cut().await?;
        let (head, mark) = self.ordered(move |database| Box::pin(async move {
            // A database of shards is written by home's shard writer, not this one (SHARD-v1 §4): its head is home's,
            // which routes a read and answers its catalog; the read's parts take their own cut across shards.
            if let Some(home) = database.sharded().and_then(|sharded| sharded.home_head()) {
                return Ok((home, database.ledger_reads.mark()));
            }
            if !matches!(database.role(), Role::Writer(_)) {
                return Err(no_writer());
            }
            database.seat_lifecycle().confirm_cut(cut).await?;
            Ok((database.head(), database.ledger_reads.mark()))
        })).await?;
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

    async fn ordered<T: Send + 'static>(
        &self, run: impl for<'a> FnOnce(&'a mut MultiDatabase) -> OperationFuture<'a, Result<T>> + Send + 'static,
    ) -> Result<T> {
        self.request(move |reply| Command::Ordered(operation(run, reply))).await
    }

    async fn after_cut<T: Send + 'static>(
        &self, run: impl for<'a> FnOnce(&'a mut MultiDatabase) -> OperationFuture<'a, Result<T>> + Send + 'static,
    ) -> Result<T> {
        self.request(move |reply| Command::AfterCut(operation(run, reply))).await
    }

    #[cfg(test)]
    pub(super) async fn inspect<T: Send + 'static>(
        &self, inspect: impl FnOnce(&MultiDatabase) -> T + Send + 'static,
    ) -> T {
        self.ordered(move |database| Box::pin(async move { Ok(inspect(database)) })).await.unwrap()
    }

    async fn request<T>(&self, command: impl FnOnce(Reply<T>) -> Command) -> Result<T> {
        let (reply, result) = oneshot::channel();
        self.input.send(command(reply)).await.map_err(|_| pipeline_closed())?;
        result.await.map_err(|_| pipeline_closed())?
    }
}

fn operation<T: Send + 'static>(
    run: impl for<'a> FnOnce(&'a mut MultiDatabase) -> OperationFuture<'a, Result<T>> + Send + 'static,
    reply: Reply<T>,
) -> Operation {
    Box::new(move |database, status| Box::pin(async move {
        let result = run(database).await;
        status.publish(database);
        let _ = reply.send(result);
    }))
}

#[async_trait::async_trait]
impl IngestPort for WriterHandle {
    async fn ingest(&self, batch: IngestBatch) -> Result<Ingested> {
        self.request(|reply| Command::Ingest(Box::new(batch), reply)).await
    }

    async fn restart(&self, bound_at: u64, snapshot_until: Option<SourceCursor>) -> Result<SourceStart> {
        self.request(|reply| Command::RestartSource { bound_at, snapshot_until, reply }).await
    }
}

/// A derived publication on its way to the log, with the erase ledgers of the lineage chain as its job was planned
/// against them: the writer refuses it once a ledger holds a newer entry.
pub(crate) struct Derived {
    pub(crate) record: PublishRecord,
    pub(crate) planned: rtdb_fold_core::erase_mask::LedgerMark,
}

impl WriterHandle {
    /// Publishes a job's output, planned against the chain's ledgers as `planned` records them, ordered between writes
    /// like a flush cut. Every derived publication of a Multi writer comes this way.
    pub async fn publish_job(&self, record: PublishRecord, planned: rtdb_fold_core::erase_mask::LedgerMark) -> Result<CatalogDecision> {
        self.request(|reply| Command::PublishDerived(Box::new(Derived { record, planned }), reply)).await
    }

    /// A publisher of what a builder makes over files it read under `planned`.
    pub fn planned(&self, planned: rtdb_fold_core::erase_mask::LedgerMark) -> PlannedPublisher<'_> {
        PlannedPublisher { pipeline: self, planned }
    }
}

/// Passive: a builder's derived publications through a writer's pipeline, each planned against the erase ledgers as
/// `planned` records them, so the writer refuses one an erase overtook while it was built.
pub struct PlannedPublisher<'a> {
    pipeline: &'a WriterHandle,
    planned: rtdb_fold_core::erase_mask::LedgerMark,
}

#[async_trait::async_trait]
impl rtdb_fold_persisted::artefact_contracts::DerivedPublisher for PlannedPublisher<'_> {
    async fn publish_derived(&self, record: PublishRecord) -> Result<CatalogDecision> {
        self.pipeline.publish_job(record, self.planned.clone()).await
    }
}

struct Staged {
    work: Work,
    write: Append,
    original_timed: bool,
}

pub(super) struct Append {
    /// The version the grant gave the frame, which its entry carries to the append (SHARD-v1 A17).
    pub(super) version: Version,
    /// The log position the frame is appended at: today the stream's position of `version`, checked again at append.
    pub(super) at: Lsn,
    pub(super) entry: Entry<Record>,
    pub(super) admit_before: Option<Timestamp>,
    /// The unpublished bytes this batch reserved at admission, released once it applies.
    pub(super) _admission: Option<Admission>,
    /// What a `Settle` takes hold of, which its record doesn't name; `None` for every other record.
    pub(super) settled: Option<Vec<Effect>>,
}

pub(super) struct Authority {
    db_log: SegmentLog,
    quarantine_registers: Option<Registers>,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
    obligation_sink: Option<Arc<dyn rtdb_store::directory::obligations::ObligationSink>>,
    clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    pub(super) writer_epoch: AppendAuthority,
    next: Lsn,
    /// The writer's stream map, which places each frame it appends on the version line.
    stream: StreamMap,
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
        for (offset, write) in writes.iter_mut().enumerate() {
            if !acknowledged::admits_entry(self.next.0, offset, write.at.0, self.writer_epoch.epoch.0, write.entry.epoch.0) {
                return Err(AttemptError::Local(order_error(
                    "The append group must follow the acknowledged prefix under the active writer epoch",
                )));
            }
            if !places_version(self.stream, write) {
                return Err(AttemptError::Local(order_error("A frame's append position does not hold the version its grant gave it")));
            }
            let frame = self.db_log.encode(write.at, self.stream, &mut write.entry, write.settled.as_deref())
                .await.map_err(AttemptError::Local)?;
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
        let append = if writes.iter().any(|write| matches!(write.entry.record, Record::Tx { .. })) {
            LogAppend::Transaction
        } else {
            match &writes[0].entry.record {
                Record::Publish(_) | Record::RootPublish(_) | Record::Removed { .. } | Record::FlushCut { .. }
                | Record::SketchesDropped { .. } => LogAppend::Flush,
                Record::Unpin { .. } | Record::Settle { .. } | Record::Refuse { .. } | Record::ForkReleased { .. } | Record::HistoryPinReleased { .. }
                | Record::EraseRecorded { .. } | Record::LineageMask { .. }
                    => LogAppend::Settlement,
                _ => LogAppend::Control,
            }
        };
        let bytes = charges.iter().sum::<u64>().saturating_add(reserve);
        self.budget.admit(bytes, append).map_err(AttemptError::Local)?;
        let trace = diagnostic_trace::enabled().then(|| {
            writes.iter().zip(&records).filter_map(|(write, (at, record))| {
                let fields = match &write.entry.record {
                    Record::Tx { payload, .. } => {
                        let TransactionRecord::Tx(tx) = TransactionRecord::decode(payload).ok()? else { return None };
                        ("log_chosen", serde_json::json!({"key_sha256": trace_digest(tx.admission().0)}))
                    }
                    record => {
                        let (original_position, outcome) = terminal_outcome(record)?;
                        ("log_terminal", serde_json::json!({"original_position": original_position, "outcome": outcome}))
                    }
                };
                Some((*at, trace_digest(&record.bytes), fields))
            }).collect::<Vec<_>>()
        });
        if let (Some(registers), Some(seat)) = (&self.quarantine_registers, self.db_log.seat()) {
            let cell = Cell::new(seat.log.db.cell.as_str());
            let db = Db(self.db_log.database);
            registers.quarantines().require_clear(&cell, db)
                .await.map_err(AttemptError::BeforeAppend)?;
            if let Some(fence) = registers.census_fences().read(&cell, db)
                .await.map_err(AttemptError::BeforeAppend)?
            {
                let fence = Timestamp(fence);
                if writes.iter().any(|write| record_min_commit_ts(&write.entry.record).is_some_and(|ts| ts < fence)) {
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
        if let Some(trace) = trace {
            for (at, payload_sha256, (event, mut fields)) in trace {
                diagnostic_trace::record(event, || {
                    fields["stream_id"] = serde_json::json!(format!("{:032x}", self.db_log.number()));
                    fields["epoch"] = serde_json::json!(self.writer_epoch.epoch.0);
                    fields["position"] = serde_json::json!(at.0);
                    fields["payload_sha256"] = serde_json::json!(payload_sha256);
                    fields
                });
            }
        }
        Ok(Appended { upper, accepted, frame_digests, restore_opening })
    }
}

pub(super) const CENSUS_FENCE_ADVANCED: &str = "rtdb.census/read-fence";

fn census_fence_advanced() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, CENSUS_FENCE_ADVANCED, "The census read fence advanced past the batch's commit time; retry")
}

pub(super) fn record_min_commit_ts(record: &Record) -> Option<Timestamp> {
    match record {
        Record::Tx { payload, .. } => match TransactionRecord::decode(payload).ok()? {
            TransactionRecord::Tx(tx) => Some(tx.commit_ts()),
            _ => None,
        },
        Record::Shard(rtdb_format::log_record::shard::ShardRecord::Apply { share, .. }) => {
            match rtdb_tx::log_entry::share_transaction(share).ok()? {
                TransactionRecord::Tx(tx) => Some(tx.commit_ts()),
                _ => None,
            }
        }
        Record::Shard(rtdb_format::log_record::shard::ShardRecord::Settle { shares, .. }) => {
            shares.iter().filter_map(|share| match rtdb_tx::log_entry::share_transaction(&share.payload).ok()? {
                TransactionRecord::Tx(tx) => Some(tx.commit_ts()),
                _ => None,
            }).min()
        }
        _ => None,
    }
}

fn trace_digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub(super) enum AttemptError {
    BeforeAppend(Anomaly),
    Local(Anomaly),
    SegmentLog(SegmentLogError),
}

struct Writer {
    database: MultiDatabase,
    status: Observations,
    input: mpsc::Receiver<Command>,
    controls: mpsc::Receiver<Control>,
}

impl Writer {
    async fn run(self) {
        let Self { mut database, status, mut input, mut controls } = self;
        let mut barrier = None;
        let mut pending = None;
        let mut closure_route = None;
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
            let command = if let Some(control) = pending.take() {
                match control {
                    Control::Shutdown(reply) => Command::Shutdown(reply),
                    Control::FenceForMove(reply) => Command::FenceForMove(reply),
                }
            } else if let Some(command) = barrier.take() {
                command
            } else {
                tokio::select! {
                    command = input.recv() => match command {
                        Some(command) => command,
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
            match &command {
                Command::Shutdown(_) | Command::FenceForMove(_) => {
                    // The `FlushCut` stays in the log, and the next writer resumes the cut.
                    if let Some(handle) = upload.take() {
                        handle.abort();
                    }
                    for (_, _, reply) in waiting.drain() {
                        let _ = reply.send(Err(no_writer()));
                    }
                }
                Command::Flush(_) | Command::Park(_) | Command::AfterCut(_) => {
                    if let Some(handle) = upload.take() {
                        Box::pin(finish_cut(&mut database, &status, handle.await, &mut waiting)).await;
                    }
                }
                _ => {}
            }
            // A database of more than one shard routes its writes to the queues of the shard writers, each running as its
            // own task and answering for itself, and flushes and parks through them (SHARD-v1 §3, §8); at N = 1 no runtime
            // is running and every command takes today's path.
            let command = if database.sharded.is_some() {
                match command {
                    // A scoped transaction's receipt is projected into its scope by counting the `rtdb$batches` rows up to
                    // its cut that write a label the scope reads, which at N > 1 every shard's stream holds: it is never
                    // inside one place. §6 does not lift it: a cross-shard transaction reads rows at `v - 1`, while the
                    // batches a scope counts are each stream's own (`ReadKey::BatchTime` is stream-local), so the count
                    // needs a batch index across streams that stage 1 has not. Refused definitely, before any shard decides.
                    Command::Transact(work) if work.scope.is_some() => {
                        let _ = work.reply.send(Err(Anomaly::unsupported(super::shard::SHARD_UNSUPPORTED,
                            "A database of shards runs no scoped transaction in stage 1")));
                        continue;
                    }
                    Command::Transact(work) => {
                        database.shard_dispatch(ShardRequest::Plain(work.request), ShardReply::Receipt(work.reply));
                        continue;
                    }
                    Command::ServingSubmit { request, epoch, expiry, reply } => {
                        match database.shard_granted(epoch, expiry).await {
                            Ok(()) => database.shard_dispatch(ShardRequest::Granted { transact: *request, expiry }, ShardReply::Receipt(reply)),
                            Err(error) => drop(reply.send(Err(error))),
                        }
                        continue;
                    }
                    Command::Funded { transaction, scope, owner, command, managed, reply } => {
                        match Box::pin(database.shard_funded(transaction, scope.is_some(), owner, command, managed)).await {
                            Ok(request) => database.shard_dispatch(request, ShardReply::Receipt(reply)),
                            Err(error) => drop(reply.send(Err(error))),
                        }
                        continue;
                    }
                    Command::Workload(request, reply) => {
                        match Box::pin(database.shard_workload(*request)).await {
                            Ok(request) => database.shard_dispatch(request, ShardReply::Workload(reply)),
                            Err(error) => drop(reply.send(Err(error))),
                        }
                        continue;
                    }
                    Command::AdapterSubmit { epoch, principal, submit, seal, grant_expiry, reply } => {
                        let request = match database.shard_adapter(epoch, Transact::adapter(principal, *submit), grant_expiry).await {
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
                            // The pipeline goes on at once; the answer is forwarded when home's writer gives it.
                            rtdb_tx::adapter_request::SubmitSeal::ReceiptOnly => {
                                drop(tokio::spawn(async move { drop(reply.send(answer.await.map(|receipt| (receipt, None)))) }));
                            }
                            // The seal reads the log holding the receipt's batch, so it waits for the receipt, and reads
                            // the database's merged view of home's log through it: home appended the submission's frame
                            // alone, at the position its stream map gives.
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
                    Command::Flush(reply) => {
                        let result = Box::pin(database.shard_flush()).await;
                        status.publish(&database);
                        let _ = reply.send(result);
                        continue;
                    }
                    Command::Park(reply) => {
                        let result = Box::pin(database.park_shards()).await;
                        status.publish(&database);
                        let _ = reply.send(result);
                        continue;
                    }
                    command => command,
                }
            } else {
                command
            };
            match command {
                Command::Transact(work) if work.batchable() => {
                    Box::pin(burst(&mut database, &status, &mut input, &mut barrier, &mut controls, &mut pending, work)).await;
                    if upload.is_none() {
                        upload = start_cut(&mut database).await;
                        status.publish(&database);
                    }
                    if let Err(error) = Box::pin(async { database.writes().advance_store_closure(&mut closure_route).await }).await {
                        tracing::warn!(code = %error.code, "A Store closure scan could not advance");
                    }
                    status.publish(&database);
                }
                Command::Transact(work) => {
                    let order = work.scope.as_ref().map_or(TransactionOrder::Local, |scope| TransactionOrder::Scoped(scope.authority()));
                    let result = Box::pin(database.apply_serial_transaction(&work.request, order)).await;
                    status.publish(&database);
                    let _ = work.reply.send(result);
                }
                Command::ServingSubmit { request, epoch, expiry, reply } => {
                    let result = Box::pin(database.apply_serial_transaction(&request, TransactionOrder::Granted { epoch, expiry })).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Command::Workload(request, reply) => {
                    let result = Box::pin(async { database.writes().managed_workload(*request).await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Command::Funded { transaction, scope, owner, command, managed, reply } => {
                    let result = Box::pin(async {
                        database.writes().execute_funded(
                            &transaction, scope.as_ref().map(Scope::authority), owner, command, managed.as_deref(),
                        ).await
                    }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Command::ScanStoreClosure(reply) => {
                        let result = Box::pin(async { database.writes().advance_store_closure(&mut closure_route).await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Command::Shutdown(reply) => {
                    let result = Box::pin(async { database.writes().shutdown_writer().await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Command::FenceForMove(reply) => {
                    let result = Box::pin(database.seat_lifecycle().fence_for_move()).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Command::Ordered(run) | Command::AfterCut(run) => run(&mut database, &status).await,
                Command::PublishStorePurgeFloor { since, keep_from, retention_micros, reads, writer, request_memory: _request_memory, reply } => {
                    let result = Box::pin(async {
                        database.store_retention().publish_store_purge_floor(since, keep_from, retention_micros, &reads, writer).await
                    }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Command::StoreVersionHold { reader, request, reply } => {
                    let result = Box::pin(async { database.store_retention().store_version_hold(reader, request).await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Command::EnterHeldStoreRead { point, reader, hold, receiver, reply } => {
                    let result = Box::pin(async {
                        database.store_retention().enter_held_store_turn(point, reader, hold, receiver).await
                    }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Command::Flush(reply) => {
                    let result = Box::pin(async { database.flush_writer().flush().await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Command::Park(reply) => {
                    let result = Box::pin(async { database.flush_writer().park().await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Command::AdapterSubmit { epoch, principal, submit, seal, grant_expiry, reply } => {
                    let result = Box::pin(async {
                        let receipt = match grant_expiry {
                            Some(expiry) => database.apply_serial_transaction(
                                &Transact::adapter(principal, *submit), TransactionOrder::Granted { epoch, expiry },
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
                Command::BindSource { retry_key, binding, cursor, reply } => {
                    let result = Box::pin(async {
                        database.source_ingest().bind_source(&retry_key, *binding, cursor).await
                    }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Command::UnbindSource { retry_key, reply } => {
                    let result = Box::pin(async { database.source_ingest().unbind_source(&retry_key).await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Command::RestartSource { bound_at, snapshot_until, reply } => {
                    let result = Box::pin(async { database.source_ingest().restart_source(bound_at, snapshot_until).await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Command::Ingest(batch, reply) => {
                    let result = Box::pin(async { database.source_ingest().ingest(*batch).await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Command::TimedStore(request, reply) => {
                    let result = Box::pin(async { database.writes().append_timed_store_serial(*request).await }).await;
                    status.publish(&database);
                    let _ = reply.send(result);
                }
                Command::PublishDerived(record, reply) => {
                    if upload.is_none() {
                        upload = start_cut(&mut database).await;
                        status.publish(&database);
                    }
                    if upload.is_some() {
                        let class = {
                            let head = database.head();
                            let rewrite = rtdb_maintenance::cap_rewrite(&head.catalog, &head.meta, &record.record).await.unwrap_or_else(|error| {
                                tracing::warn!(code = %error.code, "A derived publication's cap rewrite could not be classified; it waits as a compaction");
                                None
                            });
                            DerivedClass::of(&record.record, |erase| database.erasure().erasure_deadline(erase), rewrite)
                        };
                        if let Err((_, reply)) = waiting.offer(class, record, reply) {
                            let _ = reply.send(Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/derived-waiting-full",
                                "Derived publications are waiting for the flush cut in progress")));
                        }
                    } else {
                        let Derived { record, planned } = *record;
                        let result = Box::pin(async { database.flush_writer().publish_derived(record, planned).await }).await;
                        status.publish(&database);
                        let _ = reply.send(result);
                    }
                }
            }
        }
    }
}

/// Captures a flush cut between append groups, then uploads its files while the actor accepts more work.
async fn start_cut(database: &mut MultiDatabase) -> Option<AbortOnDropHandle<Result<UploadedCut>>> {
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
    database: &mut MultiDatabase,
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
        let Derived { record, planned } = *record;
        let result = Box::pin(database.flush_writer().publish_derived(record, planned)).await;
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
    entries: Vec<(DerivedClass, u64, Box<Derived>, Reply<CatalogDecision>)>,
    arrivals: u64,
    #[cfg(test)]
    held: Arc<std::sync::atomic::AtomicUsize>,
}

impl Waiting {
    /// Holds `record` until the cut is published, or hands it back when the slot is full.
    pub(super) fn offer(&mut self, class: DerivedClass, record: Box<Derived>, reply: Reply<CatalogDecision>)
        -> std::result::Result<(), (Box<Derived>, Reply<CatalogDecision>)>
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
    pub(super) fn drain(&mut self) -> Vec<(DerivedClass, Box<Derived>, Reply<CatalogDecision>)> {
        let mut entries = std::mem::take(&mut self.entries);
        #[cfg(test)]
        self.held.store(0, std::sync::atomic::Ordering::SeqCst);
        entries.sort_by_key(|(class, arrival, ..)| (*class, *arrival));
        entries.into_iter().map(|(class, _, record, reply)| (class, record, reply)).collect()
    }
}

async fn burst(
    database: &mut MultiDatabase,
    status: &Observations,
    input: &mut mpsc::Receiver<Command>,
    barrier: &mut Option<Command>,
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
                original_timed,
            } = staged.pop_front().expect("checked queue");
            position = Lsn(write.at.0.saturating_add(1));
            writes.push(write);
            waiters.push((work, original_timed));
            if original_timed {
                break;
            }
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
                    command = input.recv(), if input_open && pending.is_none() && barrier.is_none() && occupied < CAPACITY => {
                        match command {
                            Some(Command::Transact(work)) if work.batchable() => {
                                let mut group = vec![work];
                                fill(input, barrier, &mut group, CAPACITY - occupied);
                                stage_batch(database, &mut staged, &mut joined, group).await;
                            }
                            Some(command) => *barrier = Some(command),
                            None => input_open = false,
                        }
                    }
                }
            }
        };
        let Appended { upper, accepted, frame_digests, .. } = match result {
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
        for ((work, original_timed), position) in waiters.into_iter().zip(positions) {
            if original_timed {
                let result = async {
                    let (write, redecide) = database.writes().decide_terminal(authority.writer_epoch, position, upper)?;
                    let queued = take_redecisions(&mut staged, &redecide)?;
                    stage_batch(database, &mut staged, &mut joined, queued).await;
                    Ok(write)
                }.await;
                match result {
                    Ok(write) => staged.push_front(Staged {
                        work,
                        write,
                        original_timed: false,
                    }),
                    Err(error) => {
                        fail(
                            database,
                            status,
                            &mut staged,
                            &mut joined,
                            vec![(work, false)],
                            AttemptError::Local(error),
                        )
                        .await;
                        return;
                    }
                }
            } else {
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
}

fn take_redecisions(staged: &mut VecDeque<Staged>, keys: &[TxKey]) -> Result<Vec<Work>> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    if !staged
        .iter()
        .map(|item| item.work.key())
        .eq(keys.iter().cloned())
    {
        return Err(order_error(
            "The refused timed write returned a different queued suffix",
        ));
    }
    Ok(staged.drain(..).map(|item| item.work).collect())
}

fn fill(
    input: &mut mpsc::Receiver<Command>,
    barrier: &mut Option<Command>,
    queued: &mut Vec<Work>,
    limit: usize,
) {
    while barrier.is_none() && queued.len() < limit {
        match input.try_recv() {
            Ok(Command::Transact(work)) if work.batchable() => queued.push(work),
            Ok(command) => *barrier = Some(command),
            Err(_) => break,
        }
    }
}

async fn stage_batch(
    database: &mut MultiDatabase, staged: &mut VecDeque<Staged>, joined: &mut JoinedRetries, queued: Vec<Work>,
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
    database: &mut MultiDatabase, staged: &mut VecDeque<Staged>, joined: &mut JoinedRetries, queued: Vec<Work>,
) {
    if queued.len() > 1
        && queued
            .iter()
            .all(|work| work.scope.is_none() && !work.timed())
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
    database: &MultiDatabase,
    staged: &mut VecDeque<Staged>,
    joined: &mut JoinedRetries,
    work: Work,
    decision: Result<Planned>,
) {
    match decision {
        Ok(Planned::Append(write)) => staged.push_back(Staged {
            original_timed: work.timed(),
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

    async fn answer(&mut self, database: &MultiDatabase, work: Work, result: Result<Receipt>) {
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
        trace_store_receipt(database, &work.request, &answer);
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

fn trace_store_receipt(database: &MultiDatabase, request: &Transact, result: &Result<Receipt>) {
    if !diagnostic_trace::enabled() || request.store_append().is_none() {
        return;
    }
    let (Role::Writer(epoch), Ok(receipt)) = (database.role(), result) else { return };
    let position = receipt.basis.position();
    diagnostic_trace::record("store_receipt", || serde_json::json!({
        "key_sha256": trace_digest(&receipt.key),
        "stream_id": format!("{:032x}", database.log_number()),
        "epoch": epoch.0,
        "position": position,
        "log_position": database.state().stream.lsn(Version(position)).map(|lsn| lsn.0),
        "replayed": receipt.replayed,
        "refusal_code": match &receipt.outcome {
            rtdb_tx::transaction_api::settlement::Outcome::Refused { error } => Some(error.code.as_str()),
            _ => None,
        },
        "system_time_micros": receipt.system_time.0,
        "store_reading_micros": receipt.store_reading.map(|time| time.0),
    }));
}

async fn fail(
    database: &mut MultiDatabase,
    status: &Observations,
    staged: &mut VecDeque<Staged>,
    joined: &mut JoinedRetries,
    waiters: Vec<(Work, bool)>,
    error: AttemptError,
) {
    let error = database.writes().append_failed(error).await;
    status.publish(database);
    for (work, _) in waiters {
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
    pipeline: &mut TransactPipeline,
    buffers: &Arc<BufferPool>,
    request: &Transact,
    authority: Option<ScopedTransact<'_>>,
    admission: &mut Admission,
    decide: impl FnMut(&mut TransactPipeline, &ReadSet) -> Result<Decision>,
) -> Result<Decision> {
    let head = pipeline.read_head(request)?;
    let keys = pipeline.read_keys(request, authority);
    resolve_prefetched(pipeline, head, buffers, keys, admission, decide).await
}

async fn resolve_prefetched(
    pipeline: &mut TransactPipeline,
    head: HeadState,
    buffers: &Arc<BufferPool>,
    keys: BTreeSet<ReadKey>,
    admission: &mut Admission,
    mut decide: impl FnMut(&mut TransactPipeline, &ReadSet) -> Result<Decision>,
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
    stream: StreamMap,
    grant: super::sequencer::Grant,
    buffers: &Arc<BufferPool>,
    request: &Transact,
    authority: Option<ScopedTransact<'_>>,
    admission: &mut Admission,
    mut decide: impl FnMut(&mut TransactPipeline, Frame, &ReadSet) -> Result<Decision>,
) -> Result<Decision> {
    let decision = resolve_rounds(&mut writer.pipeline, buffers, request, authority, admission,
        |pipeline, reads| decide(pipeline, grant.frame(), reads)).await?;
    writer.took(stream, grant, &decision)?;
    Ok(decision)
}


pub(super) struct WriteState {
    pub(super) writer: Option<Speculation>,
    pub(super) decision_clock: Arc<rtdb_tx::WitnessDecisionClock>,
    /// Bytes admitted before they are absorbed into a flush.
    pub(super) unpublished: Arc<UnpublishedBudget>,
    #[cfg(test)]
    pub(super) waiting_held: Arc<std::sync::atomic::AtomicUsize>,
}

impl WriteState {
    pub(super) fn new(unpublished: Arc<UnpublishedBudget>, decision_clock: Arc<rtdb_tx::WitnessDecisionClock>) -> Self {
        Self {
            writer: None,
            decision_clock,
            unpublished,
            #[cfg(test)]
            waiting_held: Arc::default(),
        }
    }
}

pub struct Writes<'a> {
    pub(super) database: &'a mut MultiDatabase,
}

impl MultiDatabase {
    pub fn writes(&mut self) -> Writes<'_> {
        Writes { database: self }
    }
}

pub struct WriteView<'a> {
    pub(super) database: &'a MultiDatabase,
}

impl MultiDatabase {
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
        if !request.is_row_or_catalog_write() {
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
        if self.database.seat.health.prefix().is_none() {
            return Err(no_writer());
        }
        let key = retry.key();
        let read = TransactState::receipt_read_key(&key.key, key.namespace);
        self.durable_lookup(BTreeSet::from([read]), |state, reads| state.source_retry(reads, retry))
            .await.map(|(receipt, _)| receipt)
    }

    async fn write_witness(&self, request: &Transact) -> Result<Option<rtdb_log::Witnessed>> {
        if !request.is_row_or_catalog_write() || request.window.before.is_some() {
            return Ok(None);
        }
        let writer = self.database.write_state.writer.as_ref().ok_or_else(no_writer)?;
        writer.keeper_time.bounded().await.map(Some)
    }
}

impl MultiDatabase {
    /// A workload request for home's writer at N > 1 (SHARD-v1 §3): the route verifies its claims and checks its
    /// expiry by the keepers' time, as today's writer does, and home's writer prepares it at its own head. A workload
    /// transaction that anchors its receipt at a place is refused `rtdb.place/anchor-unsupported`.
    pub(super) async fn shard_workload(&self, request: workload::Request) -> Result<super::shard::ShardRequest> {
        if let workload::Operation::Submit { transaction: Some(transaction), .. } = &request.operation
            && !transaction.anchor.is_home()
        {
            return Err(Anomaly::incorrect(rtdb_tx::transact::ANCHOR_UNSUPPORTED,
                "A workload transaction may not anchor its receipt at a place yet"));
        }
        let claims = match &request.operation {
            workload::Operation::Submit { authority: authority @ WorkloadAuthority::OriginalFamilyWrite { .. }, transaction: Some(transaction), .. } => {
                let scope = authority.original_family_claim_scope(request.namespace)?;
                self.custody.tokens().verify_original_family_claims(transaction.claims(), &scope).await
            }
            workload::Operation::Submit { authority, transaction: Some(transaction), .. } => {
                let binding = authority.assignment_binding()?.ok_or_else(workload_denied)?;
                self.custody.tokens().verify_workload_claims(transaction.claims(), binding).await
            }
            _ => self.custody.tokens().verify_claims_in(std::iter::empty(), None).await,
        };
        let keeper_upper = self.keeper_time().await?.upper;
        request.check_expiry(keeper_upper)?;
        let read_keys = request.read_keys(&self.options.lineage_keys);
        Ok(super::shard::ShardRequest::Workload(Box::new(super::shard::WorkloadEntry {
            request, read_keys, claims, keeper_upper, memory: Arc::clone(&self.options.memory),
            vault: self.custody.tokens().custody_vault(),
        })))
    }
}

impl Writes<'_> {
    /// Resolves and applies one local transaction in the serial order, as the pipeline's own transactions are.
    pub(super) async fn transact(&mut self, request: &Transact) -> Result<Receipt> {
        self.database.apply_serial_transaction(request, TransactionOrder::Local).await
    }

    pub async fn managed_appointment_status(&mut self, appointment: &workload::ManagedAppointment, key: &[u8]) -> Result<Receipt> {
        appointment.check_key(key)?;
        self.database.refresh().await?;
        let writer_epoch = self.database.authority()?;
        self.database.write_view().check_managed_appointment(writer_epoch.epoch, appointment, Timestamp::MIN).await?;
        Ok(self.database.write_view().durable_lookup(appointment.read_keys(&self.database.options.lineage_keys), |state, set| appointment.status(state, set, key)).await?.0)
    }

    /// Steps along the Store closure scan's routes, past each that cannot yet progress, until a step appends a page, no
    /// route is owed, or the walk returns to the first route that could not. Answers whether a page was appended.
    pub(super) async fn advance_store_closure(&mut self, after: &mut Option<ClosureRoute>) -> Result<bool> {
        let mut first_stalled = None;
        loop {
            match self.scan_store_closure(after).await? {
                ScanStep::Appended => return Ok(true),
                ScanStep::Idle => return Ok(false),
                ScanStep::Stalled(route) if first_stalled == Some(route) => return Ok(false),
                ScanStep::Stalled(route) => { first_stalled.get_or_insert(route); }
            }
        }
    }

    async fn scan_store_closure(&mut self, after: &mut Option<ClosureRoute>) -> Result<ScanStep> {
        let Some(writer) = self.database.write_state.writer.as_ref() else { return Ok(ScanStep::Idle); };
        let head = writer.pipeline.durable().head().clone();
        let Some(claim) = head.meta.writer_claim_at(head.cut().basis.position()) else { return Ok(ScanStep::Idle); };
        let buffers = Arc::clone(&self.database.buffers);
        let mut admission = Admission::read(&self.database.options.memory)?;
        let previous = *after;
        let pipeline = &writer.pipeline;
        let (route, mut reads) = read_until(&head, &buffers, &mut admission, BTreeSet::new(),
            |set| pipeline.next_closure_scan_route(set, previous)).await?;
        let Some(route) = route else { return Ok(ScanStep::Idle); };
        *after = Some(route);
        let writer_epoch = self.database.authority()?;
        self.database.erasure().require_armed_erasure()?;
        let stream = self.database.state().stream;
        let now = (self.database.clock)();
        let commit_ts = self.database.commit_time().await?;
        let decision = loop {
            let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
            let grant = writer.grant(stream, GrantRequest::observed(now, false))?;
            match writer.pipeline.decide_closure_scan(grant.frame().with_commit_ts(commit_ts), route, claim, &reads, now)? {
                None => return Ok(ScanStep::Stalled(route)),
                Some(Decision::NeedReads(more)) => reads.merge(prefetch(&head, &buffers, &more, head.cut(), &mut admission).await?)?,
                Some(decision) => {
                    writer.took(stream, grant, &decision)?;
                    break decision;
                }
            }
        };
        let result = match plan(decision, writer_epoch, stream) {
            Ok(Planned::Append(write)) => self.commit_one(writer_epoch, write).await.map(|_| ()),
            Ok(Planned::Answer(_)) => Err(order_error("A prepared closure scan needs a log record")),
            Err(error) => Err(error),
        };
        let Err(mut error) = result else { return Ok(ScanStep::Appended); };
        if self.database.write_state.writer.as_ref().is_some_and(|writer| !writer.recovering && writer.pipeline.in_flight() != 0) {
            error = self.begin_write_recovery(AttemptError::Local(error));
        }
        if self.database.write_state.writer.as_ref().is_some_and(|writer| writer.recovering) {
            self.recover_after_failure().await;
        }
        Err(error)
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

    async fn apply_source_once(&mut self, step: &SourceStep, retry: &SourceRetry) -> Result<Receipt> {
        if let Some(receipt) = self.database.write_view().retry_source(retry).await? {
            return Ok(receipt);
        }
        let mut admission = self.database.write_view().admit_source(step)?;
        let authority = self.database.authority()?;
        self.database.erasure().require_armed_erasure()?;
        let writer = self.database.write_state.writer.as_ref().ok_or_else(no_writer)?;
        let witnessed = writer.keeper_time.bounded().await?;
        let commit_ts = self.database.commit_time_at(witnessed.upper()).await?;
        let stream = self.database.state().stream;
        let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
        let grant = writer.grant_witnessed(stream, &witnessed)?;
        let (head, reads) = writer.pipeline.source_reads(step, retry)?;
        let frame = grant.frame().with_commit_ts(commit_ts.max(writer.pipeline.meta().census_fold().moment_time()));
        let decision = resolve_prefetched(&mut writer.pipeline, head, &self.database.buffers,
            reads, &mut admission,
            |pipeline, reads| pipeline.decide_source(frame, step, reads, witnessed.lower())).await?;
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
        let mut admission = self.database.write_view().admit(request)?;
        let buffers = Arc::clone(&self.database.buffers);
        let witnessed = self.database.write_view().write_witness(request).await?;
        let now = match witnessed {
            Some(time) => time.lower(),
            None => self.database.write_view().sample_ordering_clock(request).await,
        };
        let features = self.database.write_view().write_features();
        let decide = |pipeline: &mut TransactPipeline, frame: Frame, reads: &ReadSet| match scope {
            Some(scope) => pipeline.decide_scoped(frame, request, reads, now, SCOPED_FEATURES, claims, scope),
            None => pipeline.decide(frame, request, reads, now, features, claims),
        };
        if request.validates_only() {
            let mut validating = match self.database.write_state.writer.as_ref().filter(|writer| !writer.recovering) {
                Some(_) => None,
                None => Some(self.database.write_view().new_pipeline()?),
            };
            let pipeline = match validating.as_mut() {
                Some(pipeline) => pipeline,
                None => &mut self.database.write_state.writer.as_mut().ok_or_else(no_writer)?.pipeline,
            };
            // A validation answers at the durable head and takes no position.
            let validate = |pipeline: &mut TransactPipeline, reads: &ReadSet| decide(pipeline, Frame::at(Version(0)), reads);
            return match resolve_rounds(pipeline, &buffers, request, scope, &mut admission, validate).await? {
                Decision::Answer(receipt) => Ok(Planned::Answer(receipt)),
                Decision::Append { .. } | Decision::NeedReads(_) => Err(order_error("Validation allocated a log record")),
            };
        }
        let writer_epoch = self.database.authority()?;
        self.database.erasure().require_armed_erasure()?;
        let commit_ts = match witnessed {
            Some(time) => self.database.commit_time_at(time.upper()).await?,
            None => self.database.commit_time().await?,
        };
        let stream = self.database.state().stream;
        let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
        let grant = match witnessed {
            Some(time) => writer.grant_witnessed(stream, &time)?,
            None => writer.grant(stream, GrantRequest::of(request, now, request.takes_terminal(None)))?,
        };
        let decision = resolve_at_next(writer, stream, grant, &buffers, request, scope, &mut admission,
            |pipeline, frame, reads| decide(pipeline, frame.with_commit_ts(commit_ts), reads)).await?;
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
                self.database.erasure().require_armed_erasure()?;
                let witnessed = self.database.write_view().write_witness(request).await?;
                let commit_ts = match group_commit_time {
                    Some(time) => time,
                    None => {
                        let time = match witnessed {
                            Some(time) => self.database.commit_time_at(time.upper()).await?,
                            None => self.database.commit_time().await?,
                        };
                        group_commit_time = Some(time);
                        time
                    }
                };
                let now = match witnessed {
                    Some(time) => time.lower(),
                    None => self.database.write_view().sample_ordering_clock(request).await,
                };
                if self.database.authority()?.epoch != writer_epoch.epoch { return Err(no_writer()); }
                let stream = self.database.state().stream;
                let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
                let commit_ts = commit_ts.max(writer.pipeline.meta().census_fold().moment_time());
                let commit_ts = witnessed.map_or(commit_ts, |time| commit_ts.max(time.upper()));
                let decide = |pipeline: &mut TransactPipeline, frame: Frame, reads: &ReadSet|
                    pipeline.decide(frame.with_commit_ts(commit_ts), request, reads, now, features, claims);
                let grant = match witnessed {
                    Some(time) => writer.grant_witnessed(stream, &time)?,
                    None => writer.grant(stream, GrantRequest::of(request, now, request.takes_terminal(None)))?,
                };
                let decision = resolve_at_next(writer, stream, grant, &buffers, request, None, &mut admission, decide).await?;
                plan(decision, writer_epoch, stream).map(|planned| planned.holding(admission))
            }.await;
            decisions.push(decision);
        }
        decisions
    }

    pub(super) async fn managed_workload(&mut self, request: workload::Request) -> Result<workload::Reply> {
        let result = self.managed_workload_serial(&request).await;
        if result.is_err() && self.database.write_state.writer.as_ref().is_some_and(|writer| writer.recovering) {
            self.recover_after_failure().await;
        }
        result
    }

    async fn managed_workload_serial(&mut self, request: &workload::Request) -> Result<workload::Reply> {
        self.database.refresh().await?;
        let writer_epoch = self.database.authority()?;
        let claims = match &request.operation {
            workload::Operation::Submit { authority: authority @ WorkloadAuthority::OriginalFamilyWrite { .. }, transaction: Some(transaction), .. } => {
                let scope = authority.original_family_claim_scope(request.namespace)?;
                self.database.custody.tokens().verify_original_family_claims(transaction.claims(), &scope).await
            }
            workload::Operation::Submit { authority, transaction: Some(transaction), .. } => {
                let binding = authority.assignment_binding()?.ok_or_else(workload_denied)?;
                self.database.custody.tokens().verify_workload_claims(transaction.claims(), binding).await
            }
            _ => self.database.custody.tokens().verify_claims_in(std::iter::empty(), None).await,
        };
        let now = (self.database.clock)();
        self.database.write_view().append_authority(writer_epoch.epoch)?;
        let upper = self.database.keeper_time().await?.upper;
        let decision_time = now.max(self.database.durable_transactions().cut().system_time.next()?);
        request.check_expiry(upper.max(decision_time))?;
        let (prepared, _) = self.database.write_view().durable_lookup(request.read_keys(&self.database.options.lineage_keys), |state, set| request.prepare(state, set, decision_time)).await?;
        let (mut transaction, admission) = match prepared {
            workload::Prepared::Answer(reply) => return Ok(reply),
            workload::Prepared::Append { transaction, admission } => (transaction, admission),
        };
        self.database.erasure().require_armed_erasure()?;
        let mut held = self.database.write_view().admit(&transaction)?;
        let buffers = Arc::clone(&self.database.buffers);
        let mut features = FEATURES.to_vec();
        let now = if matches!(admission.family(), WorkloadFamily::CustodyWrite | WorkloadFamily::OriginalFamilyWrite)
            && admission.cutoff().is_some()
        {
            let cutoff = admission.cutoff().filter(|cutoff| decision_time < *cutoff)
                .ok_or_else(workload_denied)?;
            if self.database.write_view().append_authority(writer_epoch.epoch)?.witnessed_lower() >= cutoff { return Err(workload_denied()); }
            for claim in transaction.claims() {
                claims.verify(claim)?;
            }
            let vault = self.database.custody.tokens().custody_vault().with_origins(self.database.durable_transactions().head().meta.custody_origins());
            prepare_custody(&mut transaction, &vault).await?;
            let clock = self.database.write_view().append_authority(writer_epoch.epoch)?.witnessed_lower();
            if clock >= cutoff { return Err(workload_denied()); }
            self.database.write_view().durable_lookup(request.read_keys(&self.database.options.lineage_keys), |state, set| request.check_effect(state, set, clock)).await?;
            features.push(ROW_CUSTODY);
            (self.database.clock)()
        } else {
            now
        };
        let commit_ts = self.database.commit_time().await?.max(upper);
        let stream = self.database.state().stream;
        let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
        let decide = |pipeline: &mut TransactPipeline, frame: Frame, reads: &ReadSet|
            pipeline.decide_workload(frame.with_commit_ts(commit_ts), &transaction, reads, now, &features, &claims, &admission);
        let grant = writer.grant(stream, GrantRequest::observed(now, transaction.takes_terminal(Some(&admission))))?;
        let decision = resolve_at_next(writer, stream, grant, &buffers, &transaction, None, &mut held, decide).await?;
        let mut write = match plan(decision, writer_epoch, stream)?.holding(held) {
            Planned::Answer(receipt) => return Ok(workload::Reply::Receipt(receipt)),
            Planned::Append(write) => write,
        };
        let original = write.at;
        write.admit_before = Some(admission.cutoff().unwrap_or(request.expires_at));
        let (upper, receipts) = self.commit_one(writer_epoch, write).await?;
        let (position, receipts) = if let Some(cutoff) = admission.cutoff() {
            // The original's own witnessed `hi`: its terminal folds that witness, and the ack waits for the terminal.
            let current = self.database.write_view().durable_lookup(request.read_keys(&self.database.options.lineage_keys), |state, set| request.check_terminal(state, set, upper, &claims)).await;
            let terminal_clock = if current.is_ok() {
                upper
            } else {
                Timestamp::MAX
            };
            let (mut terminal, _) = self.decide_terminal(writer_epoch, original, terminal_clock)
                .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
            if matches!(terminal.entry.record, Record::Settle { .. }) {
                terminal.admit_before = Some(cutoff);
            }
            let at = terminal.at;
            let (_, receipts) = self.commit_one(writer_epoch, terminal).await?;
            (at, receipts)
        } else {
            (original, receipts)
        };
        Ok(workload::Reply::Receipt(receipt_for(receipts, stream.version(position)?.0, &transaction.key)?))
    }

    pub(super) fn decide_terminal(
        &mut self,
        writer_epoch: AppendAuthority,
        at: Lsn,
        upper: Timestamp,
    ) -> Result<(Append, Vec<TxKey>)> {
        let stream = self.database.state().stream;
        let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
        let Terminal {
            position,
            record,
            redecide,
            settled,
        } = writer.pipeline.terminal(stream.version(at)?.0, upper)?;
        let at = stream.own_lsn(Version(position))?;
        let record = log_record(record)?;
        if matches!(record, Record::Refuse { .. }) {
            // The pipeline dropped every decision after the slot; none was appended, so their versions are free again.
            writer.next = next(at)?;
            writer.sequencer.resume(Version(position));
        }
        Ok((
            Append {
                version: Version(position),
                at,
                admit_before: None,
                _admission: None,
                settled: Some(settled),
                entry: Entry {
                    epoch: writer_epoch.epoch,
                    record,
                    fork_filter_digest: None,
                    witnessed: Vec::new(),
                    coordinates: Default::default(),
                },
            },
            redecide,
        ))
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
        let reload = writes.iter().any(|write| reload_writer_fold(&write.entry.record));
        let store_purge_floor = writes.iter().find_map(|write| match &write.entry.record {
            Record::StorePurgeReclaim { keep_from, .. } => Some(keep_from.0),
            _ => None,
        });
        let writer_history_floor = writes.iter().filter_map(|write| match &write.entry.record {
            Record::RootPublish(root) => Some(root.writer_history_floor),
            _ => None,
        }).max().unwrap_or(0);
        if self.database.seat.health.prefix().is_none() {
            self.database.catch_up(through).await?;
        }
        let stream = self.database.state().stream;
        let mut anchors = Vec::new();
        for write in &writes {
            anchors.extend(write.entry.witnessed.iter()
                .map(|folded| FoldMetaEffect::Witnessed { lo: Timestamp(folded.witness.lo) }));
            anchors.extend(control_effect(&write.entry.record, stream.version(write.at)?.0));
        }
        let committed_head = self.database.state().head;
        for (write, &digest) in writes.iter().zip(&frame_digests).filter(|(write, _)| write.at > committed_head && matches!(write.entry.record, Record::EraseRecorded { .. })) {
            self.database.certify_replica(writer_epoch, write.at, &write.entry.record, digest, None).await?;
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
                if let Some(record) = state.records.last()
                    && !matches!(record, Record::EraseRecorded { .. })
                {
                    if let Err(error) = self.database.certify_replica(writer_epoch, at, record, exact, Some(&state)).await {
                        self.database.install_committed(state);
                        return Err(error);
                    }
                }
            }
        }
        self.database.install_committed(state);
        self.database.certify_applied_cut(writer_epoch, self.database.state().records.last()).await?;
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
        if let Some(keep_from) = store_purge_floor {
            writer.pipeline.reclaim_store_history(keep_from)?;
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
        if let Some(writer) = &mut self.database.write_state.writer {
            tracing::debug!(database = %self.database.options.database, epoch = ?writer.writer_epoch.epoch,
                refusal = %anomaly.code, "Recovering the log writer after an interrupted write");
            writer.pipeline.withdraw();
            writer.recovering = true;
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
        self.database.recover_reclaim_history(writer_epoch).await?;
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
        let reload = state.records.iter().enumerate().any(|(offset, record)| {
            state.floor.0 + offset as u64 > acknowledged.0 && reload_writer_fold(record)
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
            let recovered = match record {
                Record::Tx { payload, .. } => Some(writer.pipeline.recover(logical, payload)),
                Record::Settle { tx } => {
                    let bytes = TransactionRecord::Settle { tx: tx.0 }.encode()?;
                    Some(writer.pipeline.recover(logical, &bytes))
                }
                Record::Refuse { tx } => {
                    let bytes = TransactionRecord::Refuse { tx: tx.0 }.encode()?;
                    Some(writer.pipeline.recover(logical, &bytes))
                }
                Record::RootPublish(root) => {
                    writer.pipeline.compact_writer_history(root.writer_history_floor)?;
                    None
                }
                Record::StorePurgeReclaim { keep_from, .. } => {
                    writer.pipeline.reclaim_store_history(keep_from.0)?;
                    None
                }
                record => {
                    if let Some(effect) = control_effect(record, logical) {
                        writer.pipeline.fold_control(effect)?;
                    }
                    None
                }
            };
            if let Some(recovered) = recovered {
                recovered?;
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
        if let Some(TransactionRecord::Refuse { tx }) = state.transactions.recover_pending() {
            let (terminal, _) = self
                .decide_terminal(writer_epoch, stream.own_lsn(Version(tx))?, Timestamp::MAX)
                .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
            self.commit_one(writer_epoch, terminal).await?;
        }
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
        self.database.write_view().require_append_admitted(&write.entry.record)?;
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
            self.database.write_view().require_append_admitted(&write.entry.record)?;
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
    /// Checks the appointment is current, and returns the reads that showed it, for the append's final check.
    pub(super) async fn check_managed_appointment(&self, epoch: WriterEpoch, appointment: &workload::ManagedAppointment, at: Timestamp) -> Result<ReadSet> {
        self.append_authority(epoch)?;
        let now = self.database.keeper_time().await?.upper.max(self.database.durable_transactions().cut().system_time.next()?).max(at);
        Ok(self.durable_lookup(appointment.read_keys(&self.database.options.lineage_keys), |state, set| appointment.check_current(state, set, now)).await?.1)
    }

    pub fn write_features(&self) -> &'static [&'static str] {
        if self.database.supports_row_custody() { CUSTODY_FEATURES } else { FEATURES }
    }

    pub(super) fn new_pipeline(&self) -> Result<TransactPipeline> {
        let state = self.database.state();
        let durable = state.transactions.clone();
        let mut pipeline = TransactPipeline::new(durable, CAPACITY)?;
        pipeline.set_lineage_erasures(self.database.ledger_reads.current());
        Ok(pipeline)
    }

    /// Whether the fold owes a Store closure scan step that can progress without another write: a scan route whose
    /// next page is ready under the current Store writer.
    pub(super) async fn store_closure_owed(&self) -> Result<bool> {
        let Some(writer) = self.database.write_state.writer.as_ref() else { return Ok(false); };
        let head = writer.pipeline.durable().head().clone();
        if head.meta.writer_claim_at(head.cut().basis.position()).is_none() { return Ok(false); }
        let pipeline = &writer.pipeline;
        let (mut after, mut first) = (None, None);
        loop {
            let mut admission = Admission::read(&self.database.options.memory)?;
            let (route, _) = read_until(&head, &self.database.buffers, &mut admission, BTreeSet::new(),
                |set| pipeline.next_closure_scan_route(set, after)).await?;
            let Some(route) = route else { return Ok(false); };
            if first == Some(route) { return Ok(false); }
            first.get_or_insert(route);
            let mut admission = Admission::read(&self.database.options.memory)?;
            let (ready, _) = read_until(&head, &self.database.buffers, &mut admission, BTreeSet::new(),
                |set| pipeline.closure_scan_ready(set, route)).await?;
            if ready { return Ok(true); }
            after = Some(route);
        }
    }

    /// Reserves unpublished room after receipt lookup and before assigning time.
    /// The reservation stays live until the batch applies.
    pub(super) fn admit(&self, request: &Transact) -> Result<Admission> {
        self.database.require_admitted(request.erasure_only())?;
        self.require_available_for_admission()?;
        self.reserve_unpublished(request.tables().iter(), request.admission_bytes()?)
    }

    fn admit_source(&self, step: &SourceStep) -> Result<Admission> {
        self.database.require_admitted(false)?;
        self.require_available_for_admission()?;
        self.reserve_unpublished(step.tables(), step.admission_bytes()?)
    }

    fn reserve_unpublished<'a>(&self, tables: impl Iterator<Item = &'a TableRef>, bytes: u64) -> Result<Admission> {
        let head = self.database.durable_transactions().head();
        let max_l0 = tables.map(|table| head.catalog.l0_count(table)).max().unwrap_or(0);
        self.database.write_state.unpublished.admit(bytes, max_l0)
    }

    fn require_available_for_admission(&self) -> Result<()> {
        if self.database.seat.seating.parking() {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/parking",
                "The database is parking and admits no new batch"));
        }
        if self.database.seat.health.prefix().is_none() {
            return Err(no_writer());
        }
        Ok(())
    }

    pub(super) fn sample_ordering_clock(&self, request: &Transact)
        -> impl std::future::Future<Output = Timestamp> + use<>
    {
        let supplied = request.store_writer_reading_floor();
        let inherited = (request.store_append().is_some() || supplied.is_some())
            .then(|| self.database.write_state.writer.as_ref()?.pipeline.last_store_reading()).flatten();
        let floor = inherited.into_iter().chain(supplied).max();
        let clock = Arc::clone(&self.database.clock);
        let skew = self.database.options.drift_micros;
        let runtime_clock = self.database.options.runtime_clock;
        async move { rtdb_tx::transact::sample_store_clock(&*clock, runtime_clock, floor, skew).await }
    }

    pub(super) fn append_authority(&self, epoch: WriterEpoch) -> Result<Authority> {
        let writer_epoch = self.database.authority()?;
        if writer_epoch.epoch != epoch {
            return Err(no_writer());
        }
        let writer = self.database.write_state.writer.as_ref().ok_or_else(no_writer)?;
        Ok(Authority {
            db_log: self.database.db_log.clone(),
            clock: Arc::clone(&self.database.clock),
            quarantine_registers: self.database.options.domain_storage.directory_registers().cloned(),
            memory: Arc::clone(&self.database.options.memory),
            obligation_sink: self.database.options.obligation_sink.clone(),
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

    pub(super) async fn refuse_pending(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        if let Some(terminal) = self.database.state().transactions.recover_pending() {
            if self.database.write_state.writer.is_some() {
                self.withdraw_writer();
                return Err(no_writer());
            }
            // No writer is installed yet: the writer epoch this database was opened under is what authorises the terminal.
            if self.database.seat.epoch.is_none_or(|opened| opened.epoch != writer_epoch.epoch) {
                return Err(no_writer());
            }
            self.append_under(writer_epoch, envelope(terminal)?).await?;
        }
        Ok(())
    }

    pub async fn original_custody_receipt(&mut self, key: &[u8], basis: Basis) -> Result<Receipt> {
        self.database.refresh().await?;
        Ok(self.database.write_view().durable_lookup(BTreeSet::new(), |state, set| state.original_custody_receipt(set, key, None, basis)).await?.0)
    }

    pub async fn store_writer_handoff_receipt(&mut self, handoff: StoreWriterHandoff) -> Result<Receipt> {
        self.database.seat_lifecycle().confirm_fresh_read().await?;
        Ok(self.database.write_view().durable_lookup(BTreeSet::new(), |state, set| state.store_writer_handoff_receipt(set, handoff)).await?.0)
    }

    pub async fn original_writer_receipt(&mut self, key: &[u8], basis: Basis) -> Result<Receipt> {
        self.database.refresh().await?;
        Ok(self.database.write_view().durable_lookup(BTreeSet::new(), |state, set| state.original_writer_receipt(set, key, None, basis)).await?.0)
    }

    pub async fn tx_status(&mut self, key: &[u8]) -> Result<Receipt> {
        self.tx_status_in(key, None).await
    }

    /// `TxStatus` for a receipt its request anchored at `anchor` (SHARD-v1 §7): a receipt lives at its anchor place,
    /// so across shards it is read where the shard owning that place answers a fresh read on it (§4), and at home, or
    /// at one shard, from home's state at the anchor's place. A receipt anchored at `Home` is read as
    /// [`Writes::tx_status`] reads it. A timed write still pending at another shard reads as unknown until its terminal.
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
                self.database.write_view().durable_lookup(first, |state, set| state.anchored_tx_status(set, key, None, anchor)).await?.0
            }
        };
        if receipt.erasure == Some(Erasure::Pending) {
            return Err(erasure_pending());
        }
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
        if receipt.erasure == Some(Erasure::Pending) {
            return Err(erasure_pending());
        }
        self.database.write_view().project_receipt(receipt, scope).await
    }

    pub(super) fn note_flush_pressure(&mut self) {
        if let Some(writer) = &mut self.database.write_state.writer
            && !std::mem::replace(&mut writer.flush_pressure, true)
        {
            self.database.applied.send_modify(|_| {});
            if let Some(notify) = &self.database.on_progress { notify(); }
        }
    }

    /// Appends `record` under `writer_epoch`, without checking that `writer_epoch`'s writer is installed.
    async fn append_under(&mut self, writer_epoch: AppendAuthority, record: Record) -> Result<Option<Receipt>> {
        self.database.require_quarantine_clear().await?;
        let at = next(self.database.state().head)?;
        let mut entry = Entry {
            epoch: writer_epoch.epoch,
            record,
            fork_filter_digest: None,
            witnessed: Vec::new(),
            coordinates: Default::default(),
        };
        let frame = self.database.db_log.encode(at, self.database.state().stream, &mut entry, None).await?;
        let tail: [u8; 32] = Sha256::digest(&frame.accepted).into();
        let exact = frame.digest;
        let encoded = frame.record;
        let charge = retained_charge(encoded.bytes.len());
        self.database.write_view().log_budget().admit(charge, LogAppend::Settlement)?;
        match self.database.db_log.append(vec![(at, encoded)]).await {
            Ok(head) if head == at => {}
            Ok(_) => {
                self.database.write_state.writer = None;
                drop(self.database.seat.health.take_ready());
                self.database.clear_exact_mirror();
                return Err(Anomaly::fault(
                    "rtdb/log-position",
                    "The append acknowledged a different position",
                ));
            }
            Err(error @ SegmentLogError::Equivocated { .. }) => return Err(self.append_failed(AttemptError::SegmentLog(error)).await),
            Err(error) => return Err(self.mutation_failed(error)),
        };
        if diagnostic_trace::enabled()
            && let Some((original_position, outcome)) = terminal_outcome(&entry.record)
        {
            diagnostic_trace::record("log_terminal", || serde_json::json!({
                "stream_id": format!("{:032x}", self.database.log_number()), "epoch": writer_epoch.epoch.0,
                "position": at.0, "payload_sha256": rtdb_value::ordered_hex::hex_bytes(&tail),
                "original_position": original_position, "outcome": outcome,
            }));
        }
        self.database.certify_replica(writer_epoch, at, &entry.record, exact, None).await?;
        let mut state = self.database
            .seat.health.take_ready()
            .expect("append requires a recovered prefix");
        let receipt = match state.apply(at, entry, charge) {
            Ok(receipt) => receipt,
            Err(error) => {
                self.database.write_state.writer = None;
                return Err(error);
            }
        };
        state.read_back(tail, exact);
        self.database.install_committed(state);
        Ok(receipt)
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
        let Ok(writer_epoch) = self.database.authority() else { return Ok(()) };
        self.refuse_pending(writer_epoch).await?;
        self.database.erasure_work().finish_pending_erasure().await
    }

    /// Appends a `Beacon`, whose signed header folds the witness of this writer's newest append, so an "after T" action
    /// does not wait on the next write for its interval to be in the log.
    pub async fn witness_beacon(&mut self) -> Result<()> {
        let writer_epoch = self.database.authority()?;
        self.append_control(writer_epoch, Record::Beacon).await
    }

    pub(super) async fn append_control(&mut self, writer_epoch: AppendAuthority, record: Record) -> Result<()> {
        Box::pin(async move {
        let write = self.reserve_control(writer_epoch, record)?;
        self.commit_one(writer_epoch, write).await?;
        Ok(())
        }).await
    }

    pub(super) async fn append_restore(
        &mut self, writer_epoch: AppendAuthority, record: Record,
    ) -> Result<Option<rtdb_log::frame_header::RestoredRecordOpening>> {
        Box::pin(async move {
            let write = self.reserve_control(writer_epoch, record)?;
            self.database.write_view().require_append_admitted(&write.entry.record)?;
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
            version: self.database.state().stream.version(at)?,
            at,
            admit_before: None,
            _admission: None,
            settled: None,
            entry: Entry {
                epoch: writer_epoch.epoch,
                record,
                fork_filter_digest: None,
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

    /// Whether the witness of this writer's newest append has waited `beta` with no append to fold it into.
    pub fn witness_beacon_due(&self, beta: std::time::Duration) -> bool {
        self.database.write_state.writer.is_some() && self.database.seat.witnessed.beacon_due(beta)
    }
}

/// The append a decision plans. The entry carries the version the grant gave it (SHARD-v1 A17); its log position is
/// where the stream holds that version, which at N = 1 is the next one the writer reserved.
pub(super) fn plan(decision: Decision, writer_epoch: AppendAuthority, stream: StreamMap) -> Result<Planned> {
    Ok(match decision {
        Decision::Answer(receipt) => Planned::Answer(receipt),
        Decision::NeedReads(_) => return Err(order_error("A decision asked for reads after its read rounds ended")),
        Decision::Append { position, record } => Planned::Append(Append {
            version: Version(position),
            at: stream.own_lsn(Version(position))?,
            admit_before: None,
            _admission: None,
            settled: None,
            entry: Entry {
                epoch: writer_epoch.epoch,
                record: log_record(record)?,
                fork_filter_digest: None,
                witnessed: Vec::new(),
                coordinates: Default::default(),
            },
        }),
    })
}

/// Whether `write`'s append position holds the version its grant gave it on `stream`.
fn places_version(stream: StreamMap, write: &Append) -> bool {
    stream.version(write.at).is_ok_and(|version| version == write.version)
}

fn reload_writer_fold(record: &Record) -> bool {
    matches!(record, Record::EraseRecorded { .. } | Record::Restored { .. } | Record::CensusRegister { .. } | Record::LineageMask { .. })
}

pub(super) fn log_record(payload: Bytes) -> Result<Record> {
    Ok(match TransactionRecord::decode(&payload)? {
        TransactionRecord::Tx(_) => Record::Tx {
            payload: payload.to_vec(),
            objects: Vec::new(),
        },
        TransactionRecord::Settle { tx } => Record::Settle { tx: Version(tx) },
        TransactionRecord::Refuse { tx } => Record::Refuse { tx: Version(tx) },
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
        Record::Fork { child, at, root } => Some(FoldMetaEffect::ForkPinned {
            child: child.into_bytes(), pin: PinnedRoot { at: at.0, root: *root },
        }),
        Record::ForkReleased { child } => Some(FoldMetaEffect::ForkReleased { child: child.into_bytes() }),
        Record::HistoryWindow { micros } => Some(FoldMetaEffect::SetHistoryWindow { micros: *micros }),
        Record::ForkMaterialized { at } => Some(FoldMetaEffect::ForkMaterialized { at: at.0 }),
        Record::HistoryPin { name, time, expires, after, original_at } => Some(FoldMetaEffect::Pin {
            name: name.clone(), time: rtdb_value::timestamp::Timestamp(*time), expires: rtdb_value::timestamp::Timestamp(*expires), at: Some(original_at.map_or(position, |at| at.0)),
            after: after.map(|after| after.0),
        }),
        Record::HistoryPinReleased { name } => Some(FoldMetaEffect::ReleasePin { name: name.clone() }),
        Record::Shard(ShardRecord::Place { places, shard, epoch }) => {
            Some(rtdb_fold_persisted::meta::place_effect(places, *shard, *epoch, position))
        }
        _ => None,
    }
}


/// `receipt` as `labels` sees it: its basis counts the `rtdb$batches` rows at the receipt's exact cut that write a
/// label the scope reads.
async fn project_scoped_receipt(
    head: &rtdb_fold_persisted::head::HeadState, storage: &Arc<rtdb_unit_store::cache::BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>, mut receipt: Receipt,
    labels: &rtdb_budget::kernel::LabelScope,
) -> Result<Receipt> {
    let cut = rtdb_value::coord::TimedCut { basis: receipt.basis, system_time: receipt.system_time };
    let position = rtdb_fold_persisted::persisted::projected_basis(head, storage, memory, cut, labels).await?;
    receipt.basis = rtdb_value::coord::Cut::new(receipt.basis.database_id(), position);
    Ok(receipt)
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
        use super::super::{seat::Seating, tests::put};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let request = put(1, 1, "original");
        let original = writer.apply_transaction(&request).await.unwrap();
        let before = writer.db_log.head().await.unwrap();
        writer.seat.seating = Seating::Parking(writer.seat.seating.held().unwrap());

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
        assert!(waiting.offer(class, Box::new(Derived { record: *record, planned: rtdb_fold_core::erase_mask::LedgerMark::default() }), oneshot::channel().0).is_ok());
    }

    #[test]
    fn a_planned_entry_carries_its_grants_version_and_the_append_checks_its_position_holds_it() {
        let epoch = AppendAuthority { epoch: rtdb_value::coord::WriterEpoch(4) };
        let record = Bytes::from(TransactionRecord::Settle { tx: 6 }.encode().unwrap());
        for offset in [0, 9] {
            let stream = StreamMap::aligned(offset);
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
        assert!(waiting.offer(DerivedClass::Compaction, Box::new(Derived { record: *record(2, None), planned: rtdb_fold_core::erase_mask::LedgerMark::default() }), oneshot::channel().0).is_err());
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
        rtdb_maintenance::gc::writer_incidents::record_writer_equivocated();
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
