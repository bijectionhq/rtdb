use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::future::BoxFuture;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_format::{database::proto::DatabaseConfig, envelope::{ReplicaBody, ReplicaEnvelope, SourceBody, SourceMessage}, log::proto::{self, resolved_tx::DbOp}};
use rtdb_format::envelope::chained::{ChainedBody, DropTableBatch};
use rtdb_index::catalog::{Admission, Limits};
use rtdb_types::kernel::Removed;
use rtdb_index::{CatalogCut, CatalogTrie, PartitionState, PreparedSearchDelta, SearchDelta, ServingSearch, Snapshot, StagedWrite};
use rtdb_storage::{Error as StorageError, IoRegion, ObjectKey, ObjectStore, log::{AppendCapacity, LogOffset, LogRecord, ReplayHead}, object_store::ReadReservation};
use rtdb_tx::{ResolveContext, ResolvedTx, SourceTransaction, TransactionResult, TransactionWriter, TxResolver, WriterPublication};
use rtdb_types::{Anomaly, AnomalyCategory, EventOp, PlacedReservation, PlacedTerminal, ReplicaPosition, Result, SourcePosition, TableRef, Term, TermSequence, Timestamp, TransactionKey, TxId};
#[cfg(feature = "checkpoint-bench")]
use rtdb_types::write_path_trace;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

use crate::promotion::{replica_read_is_empty, should_start_claim};
use crate::{FlushPolicy, PartitionLogs, ProgressMonitor, RecoveredPartition, ReplicaMetadata, ReplicaRecord, TermFence, Verdict};
use crate::open::RootPublished;
use crate::admission::AdmittedReplica;
use crate::sequencer::Reservation;
use crate::appender::{Applied, AppenderHandle, CommitLagBasis, PendingWrite, PreparedInteractivePublication, ReplicaAppender, WriteBody, complete_record, join_error, now};
use crate::logs::{APPEND_CAPACITY, DecodedReplica, KernelRecord, PartitionReplay, ReplicaFrameAttestation, STRICT_DISPATCH_CUTOFF, STRICT_DISPATCH_UNAVAILABLE, replica_decode_bound};
use crate::progress::{AppliedTransaction, DriverRestart, stopped, term_ended};
use crate::readback_identity::{TransactionEvent, matching_present_integer, own_readback_term, readback_matches_transaction, transaction_completion};
use crate::state::fail_pending;
use crate::serving::{self, NativeRequest, NativeServing, NativeServingAuthority, NativeServingHandle, SourceRequest};
use rtdb_tx::transact::{Erasure, Outcome as ServingOutcome, Receipt as ServingReceipt};

mod ack;
mod apply;
mod claim;
mod db_op;
mod erasure;
mod external_checkpoint;
mod flush_cycle;
mod fork;
mod intake;
mod kafka_fold;
mod pressure;
mod recovery;
mod source_cursor;
mod replay_frame;
mod writer_session;

use ack::readback_mismatch;
pub(crate) use apply::stale_replica_body;
use flush_cycle::{CatalogFold, FlushEvent, Flushing, pending_flush};
use pressure::Pressure;
use db_op::check_db_op;
pub use db_op::DatabaseEffects;
use erasure::first_write_erasure;

/// Supplies UTC timestamps in Unix microseconds for replication.
/// The driver, term appender and cloned handles can sample it concurrently.
pub type ReplicationClock = Arc<dyn Fn() -> Timestamp + Send + Sync>;

// The deployed clocks use the same UTC uncertainty budget as Multi.
const SERVING_CLOCK_UNCERTAINTY_MICROS: i64 = 250_000;
/// A write refused by a partition opened with `Replay::Through`.
pub const REPLAY_BOUNDED: &str = "rtdb.replication/replay-bounded";

#[async_trait]
pub trait ServingSearchBuilder: Send + Sync {
    async fn prepare(&self, snapshot: Snapshot, cancellation: &CancellationToken) -> Result<Option<ServingSearch>>;

    fn journals_deltas(&self) -> bool { false }

    async fn prepare_delta(&self, _snapshot: Snapshot, _write: Arc<StagedWrite>, _cancellation: &CancellationToken) -> Result<Option<PreparedSearchDelta>> { Ok(None) }

    async fn install_delta(&self, snapshot: Snapshot, _write: &StagedWrite, _delta: Option<SearchDelta>,
        cancellation: &CancellationToken) -> Result<Option<ServingSearch>> {
        self.prepare(snapshot, cancellation).await
    }
}

#[derive(Clone, Debug)]
pub struct ReplicationConfig {
    pub enabled: bool,
    pub may_lead: bool,
    pub external_source: bool,
    pub skipped_transactions: BTreeSet<SourcePosition>,
    pub limits: Limits,
    /// A flush cut is due once the oldest unflushed batch is this old, however few bytes it holds.
    pub flush_max_age: Duration,
    pub assertion_interval: Duration,
    pub pending_block_records: usize,
    pub pending_block_bytes: usize,
    pub election_seed: u64,
    /// Whether an idle leader appends a no-op every `assertion_interval` so that followers can tell a quiet log from a leaderless one.
    /// A placed holder needs none: only it may claim, and its liveness is its member lease.
    pub idle_heartbeat: bool,
    /// How long a node that may lead waits on an empty replica read before claiming, in place of the randomized election wait.
    pub claim_wait: Option<Duration>,
    /// Names this node's directory under `crashes/` when a leader's document write fails.
    pub node_id: String,
}
impl ReplicationConfig {
    pub const DEFAULT_FLUSH_MAX_AGE: Duration = Duration::from_secs(15 * 60);
    pub const DEFAULT_LIMITS: Limits = Limits { unpublished_bytes: 256 * 1024 * 1024, l0_files_per_table: 32 };

    /// The reference's node identity default without `XTDB_NODE_ID`, which the server configuration reads: the first group of a random UUID.
    pub fn default_node_id() -> String {
        uuid::Uuid::new_v4().to_string().split('-').next().unwrap_or_default().to_owned()
    }
}
impl Default for ReplicationConfig {
    fn default() -> Self {
        Self { enabled: true, may_lead: true, external_source: false, skipped_transactions: BTreeSet::new(), limits: Self::DEFAULT_LIMITS, flush_max_age: Self::DEFAULT_FLUSH_MAX_AGE, assertion_interval: Duration::from_millis(100),
            pending_block_records: 1024, pending_block_bytes: 64 * 1024 * 1024, election_seed: uuid::Uuid::new_v4().as_u128() as u64,
            idle_heartbeat: true, claim_wait: None, node_id: Self::default_node_id() }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role { Following, Leading(Term), Stopped }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InstalledPrefix {
    pub replica: ReplicaPosition,
    pub source: SourcePosition,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommittedErasure {
    pub transaction: TransactionKey,
    pub position: ReplicaPosition,
}

#[derive(Clone, Debug)]
pub struct DriverStatus {
    pub role: Role,
    pub highest_term: Term,
    /// Latest position consumed from the transport. Catalog effects at that position may be pending.
    pub replica_position: ReplicaPosition,
    /// Last position through which every recognized effect was installed before this status was published.
    pub installed: Option<InstalledPrefix>,
    /// The newest recovery root this node has read back.
    pub root_published: Option<RootPublished>,
    pub first_erasure: Option<CommittedErasure>,
    pub promotion_failure: Option<Anomaly>,
    pub last_flush_epoch_seconds: i64,
    pub flush_cuts: u64,
    pub interactive_ready: bool,
    /// A `Replay::Through` driver has read the first record above its bound and folds nothing more.
    pub replay_held: bool,
}

#[derive(Clone)]
pub struct ReplicationHandle {
    logs: Arc<PartitionLogs>, progress: Arc<ProgressMonitor>, status: watch::Receiver<DriverStatus>,
    commands: mpsc::Sender<Command>, cancellation: CancellationToken, clock: ReplicationClock,
    partition: Arc<PartitionState>,
    pressure: Arc<Pressure>,
    replay_through: Option<ReplicaPosition>,
}
impl ReplicationHandle {
    pub(crate) fn partition_logs(&self) -> &PartitionLogs { &self.logs }
    pub(crate) fn serving_clock(&self) -> Timestamp { (self.clock)() }
    pub fn progress(&self) -> &Arc<ProgressMonitor> { &self.progress }
    pub fn status(&self) -> DriverStatus { self.status.borrow().clone() }
    pub fn watch_status(&self) -> watch::Receiver<DriverStatus> { self.status.clone() }
    pub fn term(&self) -> Option<TermHandle> {
        match self.status.borrow().role { Role::Leading(term) => Some(TermHandle { handle: self.clone(), term }), _ => None }
    }
    /// The admission point: a request the unpublished budget or the compaction backlog cannot take is refused here,
    /// before it reaches the source log, so it leaves no record, receipt or charge.
    fn admit(&self, batch: usize) -> Result<Admission> {
        if self.replay_through.is_some() {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, REPLAY_BOUNDED,
                "A partition replayed through a fixed position takes no writes"));
        }
        self.pressure.admit(u64::try_from(batch).unwrap_or(u64::MAX))
    }
    pub async fn submit_source(&self, message: &SourceMessage, timestamp: Timestamp) -> Result<SourcePosition> {
        if self.cancellation.is_cancelled() { return Err(stopped()); }
        self.logs.require_data_intake()?;
        let _admission = self.admit(message.encoded_len())?;
        self.logs.append_source(message, timestamp).await
    }
    /// The payload includes its format header; its `Bytes` owner retains the producer's reservation through durability.
    pub async fn submit_source_encoded(&self, payload: Bytes, timestamp: Timestamp) -> Result<SourcePosition> {
        if self.cancellation.is_cancelled() { return Err(stopped()); }
        self.logs.require_data_intake()?;
        let _admission = self.admit(payload.len())?;
        self.logs.append_source_encoded(payload, timestamp).await
    }
    pub async fn submit_source_interactive(&self, request: SourceTransaction, timestamp: Timestamp) -> Result<SourcePosition> {
        if self.cancellation.is_cancelled() { return Err(stopped()); }
        if !self.status.borrow().interactive_ready {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/interactive-receipt", "The writer is preparing its interactive receipt clock"));
        }
        self.logs.require_data_intake()?;
        let bytes = request.local_interactive_retained_bytes()
            .ok_or_else(|| Anomaly::fault("rtdb.replication/interactive-intake", "Local intake requires staged interactive effects"))?;
        let _admission = self.admit(bytes)?;
        self.logs.append_source_interactive(request, timestamp).await
    }
    pub async fn await_tx(&self, id: TxId, cancellation: &CancellationToken) -> Result<Option<Arc<TransactionResult>>> { self.progress.await_tx(id, cancellation).await }
    pub async fn await_source(&self, position: SourcePosition, cancellation: &CancellationToken) -> Result<()> { self.progress.await_source(position, cancellation).await }
    pub(crate) fn serving_partition(&self) -> Option<Snapshot> {
        self.partition.current_published_snapshot()
    }
    pub(crate) async fn serving_barrier(&self, cancellation: &CancellationToken) -> Result<()> {
        let latest = self.logs.latest_replica_position()?;
        let required = self.replay_through.map_or(latest, |through| latest.min(through));
        let mut status = self.watch_status();
        let reached = cancellation.run_until_cancelled(status.wait_for(|status| {
            status.role == Role::Stopped || status.replay_held || status.installed.is_some_and(|prefix| prefix.replica >= required)
        })).await.ok_or_else(serving::interrupted)?.map_err(|_| serving::unavailable())?;
        if reached.role == Role::Stopped { return Err(serving::unavailable()); }
        Ok(())
    }
    pub(crate) async fn submit_serving_source(&self, message: &SourceMessage, cancellation: &CancellationToken) -> Result<SourcePosition> {
        cancellation.run_until_cancelled(self.submit_source(message, (self.clock)())).await
            .ok_or_else(serving::interrupted)?
    }
    pub(crate) async fn serving_validate(&self, request: NativeRequest, cancellation: &CancellationToken) -> Result<ServingReceipt> {
        let term = self.term().ok_or_else(serving::unavailable)?.term();
        let (completion, receipt) = oneshot::channel();
        cancellation.run_until_cancelled(self.commands.send(Command::ServingValidate { term, request, completion })).await
            .ok_or_else(serving::interrupted)?.map_err(|_| serving::unavailable())?;
        cancellation.run_until_cancelled(receipt).await.ok_or_else(serving::interrupted)?.map_err(|_| serving::interrupted())?
    }
    pub(crate) async fn serving_status(&self, key: Vec<u8>, lookup: serving::ReceiptLookup, cancellation: &CancellationToken) -> Result<ServingReceipt> {
        let (completion, receipt) = oneshot::channel();
        cancellation.run_until_cancelled(self.commands.send(Command::ServingStatus { key, lookup, completion })).await
            .ok_or_else(serving::interrupted)?.map_err(|_| serving::unavailable())?;
        cancellation.run_until_cancelled(receipt).await.ok_or_else(serving::interrupted)?.map_err(|_| serving::unavailable())?
    }
    /// Asks the writer for a flush cut at the source position this returns.
    pub async fn flush(&self) -> Result<SourcePosition> {
        if self.cancellation.is_cancelled() { return Err(stopped()); }
        self.logs.append_source(&SourceMessage::Protobuf(SourceBody::FlushBlock(proto::FlushBlock { expected_block_idx: None })), (self.clock)()).await
    }
    /// Cancels the owned driver; the node must join `ReplicationDriver::run` before releasing its dependencies.
    pub fn shutdown(&self) { self.cancellation.cancel(); }
}
/// The applied resume token that this term can recover from its synced local history.
pub struct RecoverableExternalToken(Arc<[u8]>);

impl RecoverableExternalToken {
    pub fn as_bytes(&self) -> &[u8] { &self.0 }
}

#[derive(Clone)]
pub struct TermHandle { handle: ReplicationHandle, term: Term }
impl TermHandle {
    pub fn term(&self) -> Term { self.term }
    /// The applied resume token covered by the store and the retained durable journal.
    pub fn recoverable_external_token(&self) -> Option<RecoverableExternalToken> {
        if self.handle.logs.retains_recovery_history() && self.handle.status.borrow().role == Role::Leading(self.term) {
            self.handle.progress.current().external_token.map(RecoverableExternalToken)
        } else {
            None
        }
    }
    /// The applied source token once this term has read back a published root: every open replays from a root.
    pub async fn recoverable_external_checkpoint(&self) -> Result<Option<RecoverableExternalToken>> {
        let status = self.handle.status.borrow();
        if status.role != Role::Leading(self.term) || status.root_published.is_none() { return Ok(None); }
        Ok(self.handle.progress.current().external_token.map(RecoverableExternalToken))
    }

    /// Appends a compaction's `Publish` in this term and returns the catalog's verdict on it once read back.
    /// The publication carries its outputs' full file descriptors, as the replica log records them.
    pub async fn publish(&self, publication: rtdb_format::PublishRecord) -> Result<rtdb_index::catalog::Decision> {
        let (sender, receiver) = oneshot::channel();
        self.handle.commands.send(Command::Publish { term: self.term, publication, completion: sender }).await.map_err(|_| term_ended())?;
        match receiver.await.map_err(|_| term_ended())?? {
            Applied::Publication(decision) => Ok(decision),
            Applied::Transaction(_) | Applied::Control => Err(invalid("A publication received a different result")),
        }
    }
    /// Appends `Removed` for names the collector has been granted, after the grant commits.
    pub async fn remove(&self, names: Vec<rtdb_types::kernel::ObjectName>) -> Result<()> {
        let (sender, receiver) = oneshot::channel();
        self.handle.commands.send(Command::Remove { term: self.term, removed: Removed { names }, completion: sender }).await.map_err(|_| term_ended())?;
        match receiver.await.map_err(|_| term_ended())?? {
            Applied::Control => Ok(()),
            Applied::Transaction(_) | Applied::Publication(_) => Err(invalid("A removal received a different result")),
        }
    }
    /// Returns once this term's installed prefix applies the retirement (trie-cat.allium: RetireTable).
    pub async fn publish_retirements(&self, mut tables: Vec<TableRef>, as_of: Timestamp) -> Result<()> {
        if tables.is_empty() {
            return Err(Anomaly::incorrect("rtdb.replication/invalid-table-retirement", "A table retirement names at least one table"));
        }
        tables.sort_unstable();
        tables.dedup();
        let batch = DropTableBatch::new(tables, as_of)?;
        let (sender, receiver) = oneshot::channel();
        self.handle.commands.send(Command::Retire { term: self.term, batch, completion: sender }).await.map_err(|_| term_ended())?;
        match receiver.await.map_err(|_| term_ended())?? {
            Applied::Control => Ok(()),
            Applied::Transaction(_) | Applied::Publication(_) => Err(invalid("Table retirement received a different result")),
        }
    }
    pub async fn submit_external(&self, writer: Box<dyn TransactionWriter>, system_time: Option<Timestamp>, token: Option<Vec<u8>>) -> Result<ExternalReceipt> {
        let (sender, receiver) = oneshot::channel();
        self.handle.commands.send(Command::External { term: self.term, writer, system_time, token, completion: sender }).await.map_err(|_| term_ended())?;
        Ok(ExternalReceipt { receiver })
    }
    pub async fn resolve_external(&self, writer: Box<dyn TransactionWriter>, system_time: Option<Timestamp>, token: Option<Vec<u8>>) -> Result<Arc<TransactionResult>> {
        self.submit_external(writer, system_time, token).await?.applied().await
    }
}

pub struct ExternalReceipt { receiver: oneshot::Receiver<Result<Applied>> }
impl ExternalReceipt {
    pub async fn applied(self) -> Result<Arc<TransactionResult>> {
        match self.receiver.await.map_err(|_| term_ended())?? {
            Applied::Transaction(result) => Ok(result),
            Applied::Control | Applied::Publication(_) => Err(invalid("External transaction received a control result")),
        }
    }

}

enum Command {
    ServingValidate { term: Term, request: NativeRequest, completion: serving::Completion },
    ServingStatus { key: Vec<u8>, lookup: serving::ReceiptLookup, completion: serving::Completion },
    Publish { term: Term, publication: rtdb_format::PublishRecord, completion: oneshot::Sender<Result<Applied>> },
    Remove { term: Term, removed: Removed, completion: oneshot::Sender<Result<Applied>> },
    Retire { term: Term, batch: DropTableBatch, completion: oneshot::Sender<Result<Applied>> },
    External { term: Term, writer: Box<dyn TransactionWriter>, system_time: Option<Timestamp>, token: Option<Vec<u8>>, completion: oneshot::Sender<Result<Applied>> },
}
impl Command {
    fn term(&self) -> Term { match self { Self::Publish { term, .. } | Self::Remove { term, .. } | Self::Retire { term, .. } | Self::External { term, .. } | Self::ServingValidate { term, .. } => *term, Self::ServingStatus { .. } => Term(0) } }
    fn fail(self, error: Anomaly) {
        match self {
            Self::Publish { completion, .. } | Self::Remove { completion, .. } | Self::Retire { completion, .. } | Self::External { completion, .. } => { let _ = completion.send(Err(error)); }
            Self::ServingValidate { completion, .. } => { let _ = completion.send(Err(serving::interrupted())); }
            Self::ServingStatus { completion, .. } => { let _ = completion.send(Err(error)); }
        }
    }
}

type Poll = BoxFuture<'static, (PartitionReplay, Result<Option<ReplayHead>>)>;
#[derive(Clone, Copy)]
enum ReplayRead {
    Source,
    Replica,
}

struct SelectedRecord {
    raw: LogRecord,
    stored: Option<ReplicaFrameAttestation>,
    decode_reservation: Arc<MemoryReservation>,
}
fn start_poll(mut tail: PartitionReplay, timeout: Duration) -> Poll {
    Box::pin(async move {
        loop {
            let result = tail.poll_head(timeout).await;
            if !matches!(result, Err(StorageError::LogFetchPending { .. })) {
                return (tail, result.map_err(Into::into));
            }
            // The observed prefix still has a record at this cursor. Keep reading
            // it before reporting an empty read to the election or source driver.
            tokio::task::yield_now().await;
        }
    })
}
async fn pending_poll(poll: &mut Option<Poll>) -> (PartitionReplay, Result<Option<ReplayHead>>) {
    match poll { Some(poll) => poll.await, None => futures::future::pending().await }
}
async fn read_replay_head(
    tail: &mut PartitionReplay,
    head: ReplayHead,
    memory: &Arc<MemoryBudget>,
    kind: ReplayRead,
    cancellation: &CancellationToken,
) -> Result<Option<SelectedRecord>> {
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => Ok(None),
        result = async {
            let raw_reservation = memory.reserve(head.allocation_bound)?;
            let decode_bound = match kind {
                ReplayRead::Source => intake::source_decode_bound(head.payload_len),
                ReplayRead::Replica => replica_decode_bound(head.payload_len),
            }?;
            let decode_reservation = memory.reserve(decode_bound)?;
            let reservation = ReadReservation::new(head.allocation_bound, raw_reservation);
            let (raw, stored) = match kind {
                ReplayRead::Source => (tail.read_head(head, reservation).await?, None),
                ReplayRead::Replica => {
                    let stored = tail.read_stored_head(head, reservation).await?;
                    (stored.record, Some(ReplicaFrameAttestation {
                        digest: stored.digest,
                        authenticated: stored.authenticated,
                    }))
                }
            };
            if raw.metadata != head.metadata || raw.payload.len() != head.payload_len {
                return Err(invalid("Log tail changed its prepared replay record"));
            }
            Ok(SelectedRecord { raw, stored, decode_reservation })
        } => result.map(Some),
    }
}
async fn pending_job(job: &mut Option<JoinHandle<Result<()>>>) -> Result<()> {
    match job { Some(job) => job.await.map_err(join_error)?, None => futures::future::pending().await }
}
struct Completion(Option<oneshot::Sender<Result<Applied>>>);
impl Drop for Completion { fn drop(&mut self) { if let Some(sender) = self.0.take() { let _ = sender.send(Err(term_ended())); } } }
struct Claim {
    term: Term,
    future: BoxFuture<'static, Result<crate::ReplicaMetadata>>,
    observed: Option<crate::ReplicaMetadata>,
}
struct AwaitedClaim {
    term: Term,
    committed: crate::ReplicaMetadata,
}
async fn pending_claim(claim: &mut Option<Claim>) -> Result<crate::ReplicaMetadata> {
    match claim { Some(claim) => claim.future.as_mut().await, None => futures::future::pending().await }
}
struct Resolution {
    /// The position the batch was resolved at: its transaction id.
    reservation: Reservation,
    future: BoxFuture<'static, (TxResolver, Result<Arc<ResolvedTx>>)>,
    completion: Completion,
    direct_admission: Option<PlacedReservation>,
    interactive: Option<Arc<OnceLock<PreparedInteractivePublication>>>,
}
async fn pending_resolution(resolution: &mut Option<Resolution>) -> (TxResolver, Result<Arc<ResolvedTx>>) {
    match resolution { Some(resolution) => resolution.future.as_mut().await, None => futures::future::pending().await }
}

struct LeaderState {
    term: Term, resolver: Option<TxResolver>, resolution: Option<Resolution>, flushing: Option<Flushing>, confirmed: bool,
    held: VecDeque<DeferredReplica>, held_bytes: usize, pending: VecDeque<Arc<PendingWrite>>,
    retirement: Option<Arc<PendingWrite>>,
    source_tail: Option<PartitionReplay>, source_poll: Option<Poll>, source_head: Option<ReplayHead>,
    waiting_strict_source: Option<StrictSource>,
    awaiting_placed: Option<SourceInput>,
    settling_placed: bool,
    appender: AppenderHandle, job: Option<JoinHandle<Result<()>>>, cancellation: CancellationToken,
    deferred_commands: VecDeque<Command>,
    /// The last source record of the batch being resolved: the source tip when its first record began resolving.
    /// As upstream's `SourceLogProcessor` resolves a poll batch in one go, the batch's records resolve back to back,
    /// and the records read back meanwhile wait until it has been resolved.
    source_batch_end: Option<SourcePosition>,
}

#[async_trait::async_trait]
impl rtdb_index::DerivedPublisher for TermHandle {
    async fn publish_derived(&self, record: rtdb_format::PublishRecord) -> Result<rtdb_index::catalog::Decision> {
        self.publish(record).await
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SourcePlacement {
    Reserved(PlacedReservation),
    Direct(PlacedReservation),
}

impl SourcePlacement {
    fn attempt(&self) -> rtdb_types::PlacedAttempt {
        match *self {
            Self::Reserved(admission) | Self::Direct(admission) => admission.attempt,
        }
    }
}

struct SourceInput {
    position: SourcePosition,
    log_time: Timestamp,
    work: SourceWork,
    placement: Option<SourcePlacement>,
    _decode_charge: Option<Arc<MemoryReservation>>,
}

enum StrictSource {
    Transaction(SourceInput),
    Interactive(SourceInput),
    Serving { position: SourcePosition, request: SourceRequest },
    Physical { record: LogRecord, decode: Arc<MemoryReservation> },
}

enum SourceWork {
    /// The decoded transaction, and its operations stream as it arrived, which a crash log copies.
    Resolve(SourceTransaction, Option<Bytes>),
    Skip(SourceMessage),
    Fence,
}

impl LeaderState {
    fn resolver(&self) -> Result<&TxResolver> { self.resolver.as_ref().ok_or_else(|| invalid("Resolver is owned by an in-flight transaction")) }
    fn resolver_mut(&mut self) -> Result<&mut TxResolver> { self.resolver.as_mut().ok_or_else(|| invalid("Resolver is owned by an in-flight transaction")) }
    fn can_poll_source(&self) -> bool {
        !self.pending_strict_write()
            && self.retirement.is_none()
            && self.awaiting_placed.is_none() && !self.settling_placed
    }
    fn pending_strict_write(&self) -> bool {
        self.pending.front().is_some_and(|pending| pending.interactive.is_some() || match &pending.body {
            WriteBody::Resolved(tx, _) => tx.staging_clock_upper().is_some(),
            WriteBody::Message(ReplicaBody::NoOp(message)) => serving::is_funded_original(message),
            _ => false,
        })
    }
    fn accepting(&self) -> bool { self.can_poll_source() && self.resolution.is_none() }
    fn drained_for_strict_source(&self) -> bool { self.pending.is_empty() }
    fn ready_source(&self) -> bool {
        self.accepting() && if self.waiting_strict_source.is_some() {
            self.drained_for_strict_source()
        } else {
            self.source_head.is_some()
        }
    }
    fn accepting_commands(&self) -> bool { self.accepting() && self.waiting_strict_source.is_none() }
    fn pending_at(&self, sequence: TermSequence) -> Option<&PendingWrite> {
        self.pending.iter().find(|write| write.sequence() == Some(sequence)).map(Arc::as_ref)
    }
    fn pending_serving_at(&self, sequence: Option<TermSequence>) -> Option<&proto::NoOp> {
        let sequence = sequence?;
        self.pending.iter().find_map(|write| {
            let WriteBody::Message(ReplicaBody::NoOp(message)) = &write.body else { return None; };
            (message.serving_record.is_some() && write.sequence() == Some(sequence)).then_some(message)
        })
    }
    fn pending_retirement_at(&self, sequence: TermSequence) -> Option<&DropTableBatch> {
        let write = self.retirement.as_ref()?;
        let WriteBody::Kernel(ChainedBody::DropTables(batch)) = &write.body else { return None; };
        (write.sequence() == Some(sequence)).then_some(batch)
    }
    fn pending_tx_at(&self, sequence: Option<TermSequence>) -> Option<(&Arc<PendingWrite>, &Arc<ResolvedTx>)> {
        self.pending.iter().find_map(|pending| {
            let WriteBody::Resolved(tx, _) = &pending.body else { return None; };
            let expected = pending.sequence()?;
            matching_present_integer(sequence.map(|sequence| sequence.0), expected.0).then_some((pending, tx))
        })
    }
    fn enqueue(&mut self, body: WriteBody, completion: Option<oneshot::Sender<Result<Applied>>>, memory: &Arc<MemoryBudget>) -> Result<()> {
        let reservation = self.appender.reserve()?;
        self.enqueue_at(reservation, body, completion, memory)
    }
    fn enqueue_at(&mut self, reservation: Reservation, body: WriteBody, completion: Option<oneshot::Sender<Result<Applied>>>, memory: &Arc<MemoryBudget>) -> Result<()> {
        let write = PendingWrite::new(body, completion, memory)?;
        reservation.fill(Arc::clone(&write), None)?;
        self.pending.push_back(write);
        Ok(())
    }
}

pub struct ReplicationDriver {
    config: ReplicationConfig, logs: Arc<PartitionLogs>, partition: Arc<PartitionState>, progress: Arc<ProgressMonitor>,
    fold: CatalogFold, flush_policy: FlushPolicy, pressure: Arc<Pressure>,
    restart: Option<Arc<DriverRestart>>,
    resolve: Arc<ResolveContext>, effects: Arc<dyn DatabaseEffects>, cancellation: CancellationToken, clock: ReplicationClock,
    serving_search: Option<Arc<dyn ServingSearchBuilder>>,
    serving: Option<NativeServing>,
    track_catalog_cut: bool,
    recognized_prefix: bool,
    applied_position: ReplicaPosition,
    installed: Option<InstalledPrefix>,
    first_erasure: Option<CommittedErasure>,
    fence: TermFence, read_position: ReplicaPosition,
    /// Set by a `Replay::Through` open: the last replica position this driver folds.
    replay_through: Option<ReplicaPosition>,
    replay_held: bool,
    claim: Option<AwaitedClaim>, claiming: Option<Claim>,
    replica_tail: Option<PartitionReplay>, replica_poll: Option<Poll>, replica_head: Option<ReplayHead>,
    leader: Option<LeaderState>, commands: mpsc::Receiver<Command>, status: watch::Sender<DriverStatus>,
    required_append_bytes: Option<u64>,
    placed_slot: Option<OrderedPlaced>,
}

#[derive(Clone, Copy)]
struct OrderedPlaced {
    reservation: PlacedReservation,
    term: Term,
    reserved_at: ReplicaPosition,
}

enum PreparedReplica {
    Ordinary(AdmittedReplica),
    Kernel(KernelRecord),
    Inert(ReplicaPosition),
}

struct DeferredReplica {
    effect: PreparedReplica,
    inert_through: Option<ReplicaPosition>,
    debt_witness: Option<ReplicaPosition>,
}

impl PreparedReplica {
    fn position(&self) -> ReplicaPosition {
        match self {
            Self::Ordinary(record) => record.metadata.position,
            Self::Kernel(record) => record.metadata.position,
            Self::Inert(position) => *position,
        }
    }

    fn retained_bytes(&self) -> usize {
        match self {
            Self::Ordinary(record) => record.retained_bytes(),
            Self::Kernel(record) => record.retained_bytes(),
            Self::Inert(_) => 0,
        }
    }
}
impl ReplicationDriver {
    pub fn new(config: ReplicationConfig, logs: Arc<PartitionLogs>, recovered: RecoveredPartition, progress: Arc<ProgressMonitor>, resolve: Arc<ResolveContext>, effects: Arc<dyn DatabaseEffects>, cancellation: CancellationToken) -> Result<(ReplicationHandle, Self)> {
        Self::new_with_clock(config, logs, recovered, progress, resolve, effects, cancellation, Arc::new(now))
    }

    /// Uses the supplied clock for replica writes, default external transaction time candidates, maintenance writes and flush deadlines.
    /// The clock is sampled during construction and when recording flush time.
    /// Source submissions accept caller timestamps, and log providers determine the timestamps in records.
    /// Returns a handle and an idle driver after checking configuration, recovered progress, log boundaries and memory admission.
    pub fn new_with_clock(
        config: ReplicationConfig, logs: Arc<PartitionLogs>, mut recovered: RecoveredPartition,
        progress: Arc<ProgressMonitor>, resolve: Arc<ResolveContext>, effects: Arc<dyn DatabaseEffects>,
        cancellation: CancellationToken, clock: ReplicationClock,
    ) -> Result<(ReplicationHandle, Self)> {
        if config.assertion_interval.is_zero() || config.pending_block_records == 0 || config.pending_block_bytes == 0 { return Err(invalid("Replication intervals and pending-block limits must be positive")); }
        let applied = progress.current();
        if applied.tx_key != recovered.progress.tx_key || applied.source_position != recovered.progress.source_position || applied.external_token != recovered.progress.external_token {
            return Err(invalid("Progress monitor does not describe the recovered partition"));
        }
        let read_position = recovered.replica_start();
        let replay_through = recovered.replay_through();
        if replay_through.is_some() && config.may_lead {
            return Err(invalid("A partition replayed through a fixed position cannot lead"));
        }
        logs.validate_source_boundary(&resolve.database, recovered.progress.source_position)?;
        let track_catalog_cut = config.enabled;
        let initial = DriverStatus { role: Role::Following, highest_term: recovered.fence.highest_term(), replica_position: read_position,
            installed: None, first_erasure: None, root_published: recovered.root_published.clone(), promotion_failure: None,
            last_flush_epoch_seconds: 0, flush_cuts: 0, interactive_ready: false, replay_held: false };
        let (status, receiver) = watch::channel(initial);
        let (sender, commands) = mpsc::channel(128);
        let fold = CatalogFold::open(&recovered)?;
        let pressure = Arc::new(Pressure::new(config.limits)?);
        pressure.observe(&recovered.catalog);
        pressure.set_live(recovered.partition.value().live().live_batch_bytes());
        let handle = ReplicationHandle { logs: Arc::clone(&logs), progress: Arc::clone(&progress), status: receiver, commands: sender, cancellation: cancellation.clone(), clock: Arc::clone(&clock), partition: Arc::clone(&recovered.partition), pressure: Arc::clone(&pressure), replay_through };
        let flush_policy = FlushPolicy::for_budget(config.limits.unpublished_bytes, config.flush_max_age);
        let replica_tail = recovered.take_replay_tail(&logs, read_position)?;
        let restart = if config.enabled { progress.prepare_driver_restart() } else { None };
        Ok((handle, Self { config, logs, partition: recovered.partition, progress, fold, flush_policy, pressure,
            restart, resolve, effects, cancellation, clock, track_catalog_cut, recognized_prefix: true, applied_position: read_position, installed: None, first_erasure: None, fence: recovered.fence,
            read_position, replay_through, replay_held: false, claim: None, claiming: None, replica_tail, replica_poll: None, replica_head: None, leader: None, commands, status, serving_search: None, serving: None, required_append_bytes: None, placed_slot: None }))
    }

    pub fn with_serving_search(mut self, builder: Arc<dyn ServingSearchBuilder>) -> Self {
        self.serving_search = Some(builder);
        self
    }

    pub async fn attach_native_serving(&mut self, replication: ReplicationHandle, authority: NativeServingAuthority) -> Result<NativeServingHandle> {
        if let Some(keys) = &authority.checkpoints {
            keys.keys.create(keys.generation).await?;
        }
        let store = Arc::clone(self.resolve.storage.object_store());
        let head = self.partition.value().head()?;
        let (mut serving, view) = NativeServing::open(authority.clone(), store, head, Arc::clone(&self.resolve.memory));
        let source_authority = Arc::clone(&serving.source_authority);
        let source_replies = Arc::clone(&serving.source_replies);
        if !self.config.external_source && self.resolve.decision_clock.as_ref().is_some_and(|clock| clock.supports_funded_offers()) {
            serving.funded_record_limit = self.logs.replica_timed_original_append_limit().map(|limit| limit.saturating_sub(1024));
        }
        let funded_record_limit = serving.funded_record_limit;
        self.serving = Some(serving);
        Ok(NativeServingHandle { replication, view, authority, source_authority, source_replies, funded_record_limit,
            storage: Arc::clone(&self.resolve.storage), memory: Arc::clone(&self.resolve.memory) })
    }

    pub async fn run(mut self) -> Result<()> {
        let result = self.run_inner().await;
        let shutdown = self.demote().await.map(|_| ());
        self.commands.close();
        while let Ok(command) = self.commands.try_recv() { command.fail(stopped()); }
        let outcome = result.and(shutdown);
        let failure = outcome.as_ref().err()
            .filter(|error| error.category != AnomalyCategory::Interrupted)
            .cloned();
        self.progress.driver_stopped(failure);
        self.publish_status(Role::Stopped);
        outcome
    }
    async fn run_inner(&mut self) -> Result<()> {
        if !self.config.enabled {
            self.cancellation.cancelled().await;
            return Ok(());
        }
        let cancellation = self.cancellation.clone();
        if cancellation.is_cancelled() { return Ok(()); }
        let tail = match self.replica_tail.take() {
            Some(tail) => Ok(tail),
            None => self.logs.replica_replay(self.read_position).await,
        };
        if cancellation.is_cancelled() { return Ok(()); }
        let mut tail = tail?;
        if self.cancellation.is_cancelled() { return Ok(()); }
        self.require_transferred_debt(self.read_position)?;
        self.update_installed_prefix()?;
        self.progress.driver_initialized(self.restart.take())?;
        self.publish_status(self.role());
        if self.config.may_lead && self.fence.highest_term() == Term(0) {
            let Some(first) = cancellation
                .run_until_cancelled(tail.poll_head(Duration::ZERO))
                .await
            else {
                return Ok(());
            };
            match first {
                Ok(Some(head)) => self.replica_head = Some(head),
                Ok(None) => self.lead_after_empty_read(0)?,
                Err(StorageError::LogFetchPending { .. }) => {}
                Err(error) => return Err(error.into()),
            }
        }
        self.replica_tail = Some(tail);
        let capacity_interval = self.config.assertion_interval.clamp(Duration::from_millis(1), Duration::from_secs(1));
        let mut capacity_poll = tokio::time::interval(capacity_interval);
        capacity_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            if self.cancellation.is_cancelled() { return Ok(()); }
            self.prepare_turn().await?;
            self.prepare_polls();
            enum Event { ReplicaPolled(PartitionReplay, Result<Option<ReplayHead>>), Replica, SourcePolled(PartitionReplay, Result<Option<ReplayHead>>), Source, Command(Option<Command>), Deferred, Appender(Result<()>), Resolved(TxResolver, Result<Arc<ResolvedTx>>), Flushed(FlushEvent), Claimed(Result<crate::ReplicaMetadata>), Capacity }
            let ready_replica = self.replica_head.is_some();
            let waiting_for_checkpoint = self.waiting_for_checkpoint();
            let checkpoint_blocks_commands = waiting_for_checkpoint;
            let placed_open = self.placed_slot.is_some();
            let serving_timed = self.serving_holds_source();
            let ready_source = self.ready_source();
            let accept_commands = self.leader.as_ref().is_none_or(|leader| {
                (!checkpoint_blocks_commands && !placed_open && !serving_timed && leader.accepting_commands())
                    || leader.deferred_commands.len() < 128
            });
            let check_capacity = waiting_for_checkpoint
                && self.leader.as_ref().is_some_and(|leader| leader.confirmed && leader.accepting());
            let mut empty_poll = None;
            let mut empty_job = None;
            let mut empty_resolution = None;
            let mut empty_flushing = None;
            let (source_poll, job, resolution, flushing, ready_source, ready_deferred) = match self.leader.as_mut() {
                Some(leader) => {
                    let ready_deferred = !checkpoint_blocks_commands && !placed_open && !serving_timed && leader.accepting_commands()
                        && !leader.deferred_commands.is_empty();
                    (&mut leader.source_poll, &mut leader.job, &mut leader.resolution, &mut leader.flushing, ready_source, ready_deferred)
                }
                None => (&mut empty_poll, &mut empty_job, &mut empty_resolution, &mut empty_flushing, false, false),
            };
            let event = tokio::select! {
                _ = self.cancellation.cancelled() => return Ok(()),
                _ = async {}, if ready_replica => Event::Replica,
                (tail, head) = pending_poll(&mut self.replica_poll) => Event::ReplicaPolled(tail, head),
                result = pending_job(job) => Event::Appender(result),
                result = pending_claim(&mut self.claiming) => Event::Claimed(result),
                (resolver, result) = pending_resolution(resolution) => Event::Resolved(resolver, result),
                event = pending_flush(flushing) => Event::Flushed(event),
                (tail, head) = pending_poll(source_poll) => Event::SourcePolled(tail, head),
                _ = async {}, if ready_source => Event::Source,
                _ = async {}, if ready_deferred => Event::Deferred,
                command = self.commands.recv(), if accept_commands => Event::Command(command),
                _ = capacity_poll.tick(), if check_capacity => Event::Capacity,
            };
            match event {
                Event::ReplicaPolled(tail, head) => {
                    self.replica_poll = None; self.replica_tail = Some(tail);
                    self.replica_head = head?;
                    self.lead_after_empty_read(usize::from(self.replica_head.is_some()))?;
                }
                Event::Replica => {
                    if !self.consume_replica_batch().await? { return Ok(()); }
                }
                Event::SourcePolled(tail, head) => self.source_polled(tail, head).await?,
                Event::Source => {
                    if let Some(leader) = &mut self.leader && leader.source_batch_end.is_none() {
                        leader.source_batch_end = Some(self.logs.latest_source_position()?);
                    }
                    self.resolve_next_source().await?;
                    self.continue_source_batch().await?;
                }
                Event::Resolved(resolver, result) => self.resolution_finished(resolver, result).await?,
                Event::Flushed(event) => self.flush_finished(event).await?,
                Event::Claimed(result) => self.claim_finished(result).await?,
                Event::Deferred => {
                    if let Some(command) = self.leader.as_mut().and_then(|leader| leader.deferred_commands.pop_front()) { self.command(command).await?; }
                }
                Event::Command(Some(command)) => self.command(command).await?,
                Event::Command(None) => return Ok(()),
                Event::Capacity => {
                    if check_capacity && let Ok(Some(capacity)) = self.logs.available_append_capacity().await {
                        self.resume_after_capacity(capacity).await?;
                    }
                }
                Event::Appender(result) => {
                    if let Some(leader) = &mut self.leader { leader.job = None; }
                    match result {
                        Err(error) if matches!(error.code.as_str(), STRICT_DISPATCH_CUTOFF | STRICT_DISPATCH_UNAVAILABLE) => {
                            // Drop the speculative suffix before the source can be resolved again.
                            self.finish_term_replay().await?;
                            self.start_claim()?;
                        }
                        Err(error) if error.code == APPEND_CAPACITY => {
                            let required_bytes = error.context.get("required-bytes").and_then(|value| value.as_u64())
                                .ok_or_else(|| invalid("Ordinary append refusal has no byte charge"))?;
                            // The refusal is ordered and the rejected append never entered replay.
                            // Reuse the same journal grant and rebuild the local term from its applied prefix.
                            self.logs.suspend_data(true);
                            self.finish_term_replay().await?;
                            self.required_append_bytes = Some(required_bytes);
                            self.start_claim()?;
                        }
                        Err(error) => return Err(error),
                        Ok(()) if self.cancellation.is_cancelled() => return Ok(()),
                        Ok(()) => return Err(invalid("Replica append pump exited during an active term")),
                    }
                }
            }
        }
    }
    /// The work each turn of the event loop does before it waits, which a batch also does between its records.
    async fn prepare_turn(&mut self) -> Result<()> {
        self.drive_serving_terminal().await?;
        self.drive_placed_slot()?;
        if self.flush_due() {
            self.start_flush()?;
        }
        Ok(())
    }
    /// Returns false when cancelled.
    async fn consume_replica_batch(&mut self) -> Result<bool> {
        if self.replica_head.is_none() { return Ok(true); }
        let end = self.logs.latest_replica_position()?;
        while let Some(head) = self.replica_head {
            if let Some(through) = self.replay_through
                && ReplicaPosition::from_epoch_offset(self.logs.replica_epoch, head.metadata.offset.0)? > through
            {
                // Dropping the tail stops every later poll: nothing past the bound is read, so nothing is folded.
                self.replica_head = None;
                self.replica_tail = None;
                self.replay_held = true;
                self.publish_status(self.role());
                return Ok(true);
            }
            let tail = self.replica_tail.as_mut().ok_or_else(|| invalid("Prepared replica head has no tail"))?;
            let memory = self.leader.as_ref().and_then(|leader| leader.pending.front())
                .and_then(|write| write.interactive.as_ref()).map_or(self.logs.memory(), |prepared| &prepared.io);
            let Some(record) = read_replay_head(tail, head, memory, ReplayRead::Replica, &self.cancellation).await? else { return Ok(false); };
            self.replica_head = None;
            let position = crate::open::kernel_position(ReplicaPosition::from_epoch_offset(self.logs.replica_epoch, record.raw.metadata.offset.0)?, &self.logs)?;
            let following = self.leader.is_none();
            // A follower folds only what another writer appended, so a record it cannot fold is refused on every node.
            self.consume_record(record.raw, record.stored, Some(record.decode_reservation)).await
                .map_err(|error| if following { crate::quarantine::install_refused(position.0, error) } else { error })?;
            if self.cancellation.is_cancelled() { return Ok(false); }
            if self.read_position >= end { break; }
            self.prepare_turn().await?;
            if self.replica_poll.is_some() || self.replica_head.is_some() { break; }
            let Some(tail) = self.replica_tail.as_mut() else { break; };
            match tail.poll_head(Duration::ZERO).await {
                Ok(head) => self.replica_head = head,
                Err(StorageError::LogFetchPending { .. }) => break,
                Err(error) => return Err(error.into()),
            }
        }
        Ok(true)
    }
    /// The journal refused an append for capacity; the source stays closed until the provider reports room.
    fn waiting_for_checkpoint(&self) -> bool {
        self.required_append_bytes.is_some()
    }

    fn serving_holds_source(&self) -> bool {
        self.serving.as_ref().is_some_and(NativeServing::holds_source)
    }

    /// The upper bound of a signed stamp drawn now, after a funded original was read back: its terminal settles only
    /// if this precedes the journal cutoff. Without a stamp the original's durability is unproven, so it refuses.
    async fn funded_durable_by(&mut self) -> Result<Timestamp> {
        let Some(clock) = self.resolve.decision_clock.clone() else { return Ok(Timestamp::MAX); };
        let stamp = self.cancellation.run_until_cancelled(clock.durable_by()).await.ok_or_else(stopped)?;
        Ok(stamp.unwrap_or(Timestamp::MAX))
    }

    async fn drive_serving_terminal(&mut self) -> Result<()> {
        // An own timed write's terminal position is already reserved, and every later record waits behind it.
        let reserved = self.serving.as_ref().is_some_and(NativeServing::holds_terminal_slot);
        if !reserved && (self.placed_slot.is_some() || !self.leader.as_ref().is_some_and(|leader| {
            leader.confirmed && leader.resolution.is_none()
                && leader.awaiting_placed.is_none() && !leader.settling_placed
                && !leader.pending.front().is_some_and(|pending| pending.interactive.is_some())
        })) { return Ok(()); }
        let upper = if self.serving.as_ref().is_some_and(NativeServing::settles_funded) {
            self.funded_durable_by().await?
        } else {
            Timestamp((self.clock)().0.saturating_add(SERVING_CLOCK_UNCERTAINTY_MICROS))
        };
        let Some(serving) = &mut self.serving else { return Ok(()); };
        let appender = self.leader.as_ref().ok_or_else(term_ended)?.appender.clone();
        let Some((at, message)) = serving.progress_timed(upper, || appender.reserve())? else { return Ok(()); };
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        leader.enqueue_at(at, WriteBody::Message(ReplicaBody::NoOp(message)), None, &self.resolve.memory)?;
        if self.flush_due() { self.start_flush()?; }
        Ok(())
    }

    async fn resume_after_capacity(&mut self, capacity: AppendCapacity) -> Result<()> {
        let Some(required) = self.required_append_bytes else { return Ok(()); };
        if capacity.available_bytes >= required {
            let tail = self.logs.source_replay(self.progress.current().source_position).await?;
            self.leader.as_mut().ok_or_else(term_ended)?.source_tail = Some(tail);
            self.required_append_bytes = None;
            self.logs.suspend_data(false);
        } else {
            // A flush cut's publish lets the journal trim, which is what frees the room.
            self.start_flush()?;
        }
        Ok(())
    }

    fn prepare_polls(&mut self) {
        if self.replica_poll.is_none() && self.replica_head.is_none() {
            if let Some(tail) = self.replica_tail.take() {
                self.config.election_seed = self.config.election_seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                let factor = 5 + self.config.election_seed % 6;
                let timeout = match self.config.claim_wait {
                    Some(wait) if self.config.may_lead && self.leader.is_none() => wait,
                    _ => self.config.assertion_interval.saturating_mul(factor as u32),
                };
                self.replica_poll = Some(start_poll(tail, timeout));
            }
        }
        if !self.waiting_for_checkpoint() && self.placed_slot.is_none() && let Some(leader) = &mut self.leader {
            if leader.can_poll_source() && leader.waiting_strict_source.is_none()
                && leader.source_poll.is_none() && leader.source_head.is_none() {
                if let Some(tail) = leader.source_tail.take() { leader.source_poll = Some(start_poll(tail, self.config.assertion_interval)); }
            }
        }
    }
    fn prepares_local_interactive(&self) -> bool {
        self.logs.uses_volatile_intake() && self.resolve.owned_witness_scope.is_none()
            && !self.config.external_source && self.serving_search.is_none()
    }

    fn publish_status(&self, role: Role) {
        let value = self.partition.value();
        let (promotion_failure, last_flush_epoch_seconds, flush_cuts, previous_interactive_ready) = {
            let status = self.status.borrow();
            (status.promotion_failure.clone(), status.last_flush_epoch_seconds, status.flush_cuts,
                status.role == role && status.interactive_ready)
        };
        let interactive_ready = matches!(role, Role::Leading(_)) && self.prepares_local_interactive()
            && self.leader.as_ref().and_then(|leader| leader.resolver.as_ref())
                .map_or(previous_interactive_ready, TxResolver::receipt_clock_ready);
        self.status.send_replace(DriverStatus { role, highest_term: self.fence.highest_term(), replica_position: self.read_position,
            interactive_ready, installed: self.installed, first_erasure: self.first_erasure,
            root_published: self.fold.root_published().cloned(), promotion_failure, last_flush_epoch_seconds, flush_cuts,
            replay_held: self.replay_held });
    }
    #[cfg(test)]
    async fn consume(&mut self, raw: LogRecord) -> Result<()> {
        self.consume_record(raw, None, None).await
    }
    async fn consume_record(&mut self, raw: LogRecord, stored: Option<ReplicaFrameAttestation>, decode_reservation: Option<Arc<MemoryReservation>>) -> Result<()> {
        #[cfg(feature = "checkpoint-bench")]
        let started = write_path_trace::start(&self.resolve.database);
        let position = ReplicaPosition::from_epoch_offset(self.logs.replica_epoch, raw.metadata.offset.0)?;
        if position <= self.read_position { return Err(invalid("Replica reader did not advance")); }
        if self.claim.as_ref().is_some_and(|claim| claim.committed.position < position) {
            return Err(invalid("The replica reader passed the committed claim"));
        }
        let own_term = self.leader.as_ref().map(|leader| leader.term);
        // Buffered read-back may outlive this leader and be applied as follower replay.
        let at_claim = self.claim.as_ref().is_some_and(|claim| claim.committed.position == position);
        if let Some(barrier) = rtdb_format::envelope::barrier::Barrier::decode(&raw.payload)? {
            if at_claim {
                return Err(invalid("The committed claim has a different replica body"));
            }
            if let Some(authenticated) = stored.and_then(|frame| frame.authenticated)
                && !barrier.matches_selector(authenticated.header.coordinate)
            {
                return Err(Anomaly::fault(
                    "rtdb/journal-regressed",
                    "The barrier disagrees with the authenticated selector",
                ));
            }
            self.apply_or_hold(PreparedReplica::Inert(position)).await?;
            self.read_position = position;
            self.update_installed_prefix()?;
            self.publish_status(self.role());
            return Ok(());
        }
        let immediate = !at_claim
            && self.leader.as_ref().is_some_and(|leader| leader.resolution.is_none());
        let decoded = {
            let expected = |sequence| own_term.and_then(|term| self.own_pending_tx_at(term, sequence))
                .and_then(|pending| pending.append_stamp()?.fingerprint);
            self.logs.decode_readback(raw, stored, decode_reservation, own_term, immediate.then_some(&expected as &dyn Fn(_) -> _))?
        };
        let decoded = match decoded {
            DecodedReplica::Kernel(record) => {
                if at_claim {
                    return Err(invalid("The committed claim has a different replica body"));
                }
                let admission = self.fence.admit(record.frame.term, Some(record.frame.sequence))?;
                if self.leader.as_ref().is_some_and(|leader| admission.highest_term > leader.term || admission.verdict == Verdict::Voided) {
                    self.finish_term_replay().await?;
                }
                if admission.verdict == Verdict::Apply {
                    if let ChainedBody::FormatFloor { version } = &record.frame.body {
                        rtdb_format::require_format(*version)?;
                    }
                    let at = crate::open::kernel_position(position, &self.logs)?;
                    let header = self.fold.check_kernel_link(&record.frame, at, record.stored)?;
                    self.apply_or_hold(PreparedReplica::Kernel(record)).await?;
                    self.fold.advance_header(header);
                } else {
                    self.apply_or_hold(PreparedReplica::Inert(position)).await?;
                }
                self.read_position = position;
                self.update_installed_prefix()?;
                self.publish_status(self.role());
                if admission.verdict == Verdict::Voided { self.start_claim()?; }
                return Ok(());
            }
            decoded => decoded,
        };
        let (observed_term, admission, record, lost_prefix) = match decoded {
            DecodedReplica::Known(record) => {
                #[cfg(feature = "checkpoint-bench")]
                if started.is_some() && let ReplicaBody::ResolvedTx(message) = &record.envelope.message {
                    let source = message.src_msg_id.or_else(|| {
                        let pending = self.own_pending_tx_at(record.envelope.term, record.envelope.term_sequence)?;
                        let WriteBody::Resolved(transaction, _) = &pending.body else { return None; };
                        Some(transaction.source_position().0)
                    });
                    if let Some(source) = source {
                        write_path_trace::replica_read(&self.resolve.database, source, position.offset(), started);
                    }
                }
                let term = record.envelope.term;
                let (admission, record) = self.fence.admit_record(record, self.fold.header().prev)?;
                (term, admission, record, false)
            }
            DecodedReplica::Kernel(_) => unreachable!("kernel frames are applied above"),
            DecodedReplica::Unrecognized { term, sequence } => {
                let admission = self.fence.admit(term, sequence)?;
                let lost_prefix = admission.verdict == Verdict::Apply;
                if lost_prefix {
                    if let Some(pending) = self.own_pending_tx_at(term, sequence) {
                        let error = readback_mismatch(None);
                        pending.finish_readback_failure(error.clone());
                        return Err(error);
                    }
                    if self.leader.as_ref().is_some_and(|leader| leader.term == term && leader.pending_serving_at(sequence).is_some()) {
                        return Err(invalid("Read-back omitted the writer's serving decision"));
                    }
                }
                if self.logs.is_copied_replica_position(position) {
                    return Err(invalid("The held transfer contains an unrecognized replica frame"));
                }
                self.recognized_prefix &= !lost_prefix;
                (term, admission, None, lost_prefix)
            }
        };
        let opened_claim = record.as_ref().filter(|record| {
            admission.opens_term()
                && matches!(&record.envelope.message, ReplicaBody::NoOp(noop) if noop == &proto::NoOp::default())
        }).map(|record| record.metadata);
        if let Some(claim) = &mut self.claiming
            && observed_term == claim.term
            && let Some(metadata) = opened_claim
        {
            claim.observed = Some(metadata);
        }
        let wins = at_claim && self.claim.take().is_some_and(|claim| {
            claim.term == observed_term && opened_claim == Some(claim.committed)
        });
        if at_claim && !wins {
            return Err(invalid("The replica record differs from the committed claim"));
        }
        if self.leader.as_ref().is_some_and(|leader| lost_prefix || admission.highest_term > leader.term || admission.verdict == Verdict::Voided) {
            self.finish_term_replay().await?;
        }
        if let Some(record) = record {
            let neutral = matches!(&record.envelope.message, ReplicaBody::NoOp(noop) if noop == &proto::NoOp::default());
            if !neutral && self.applied_position == self.read_position {
                rtdb_format::require_format(self.fold.meta().format_floor())?;
            }
            let header = record
                .link
                .map(|(header, stored)| self.fold.check_ordinary_link(header, stored))
                .transpose()?;
            let sequence = record.envelope.term_sequence;
            let expected = if immediate && Some(observed_term) == own_term {
                self.own_pending_tx_at(observed_term, sequence).and_then(|pending| pending.append_stamp()?.fingerprint)
            } else { None };
            let record = record.resolve_payload_for_readback(&self.logs, expected).await.inspect_err(|error| {
                if let Some(pending) = self.own_pending_tx_at(observed_term, sequence) {
                    pending.finish_readback_failure(error.clone());
                }
            })?;
            self.validate_own_readback(&record)?;
            let prepared = if neutral {
                PreparedReplica::Inert(position)
            } else {
                PreparedReplica::Ordinary(record)
            };
            self.apply_or_hold(prepared).await?;
            if let Some(header) = header { self.fold.advance_header(header); }
        } else {
            self.apply_or_hold(PreparedReplica::Inert(position)).await?;
        }
        self.read_position = position;
        self.update_installed_prefix()?;
        if wins { self.try_promote().await?; }
        self.publish_status(self.role());
        if admission.verdict == Verdict::Voided { self.start_claim()?; }
        Ok(())
    }
    fn require_transferred_debt(&self, position: ReplicaPosition) -> Result<()> {
        let Some(transfer) = self.logs.placed_transfer() else { return Ok(()); };
        if position.after_offset(self.logs.replica_epoch) != transfer.through {
            return Ok(());
        }
        match (self.placed_slot, transfer.debt.as_ref()) {
            (None, None) => Ok(()),
            (Some(slot), Some(debt)) if debt.term == slot.term.0
                && debt.reserved_at == slot.reserved_at.after_offset(self.logs.replica_epoch)
                && PlacedReservation::decode(&debt.reservation)? == slot.reservation => Ok(()),
            _ => Err(invalid("The installed transfer differs from its sealed placed debt census")),
        }
    }

    fn is_transferred_debt_cut(&self, position: ReplicaPosition) -> bool {
        self.logs.placed_transfer().is_some_and(|transfer| {
            position.after_offset(self.logs.replica_epoch) == transfer.through
        })
    }

    async fn command(&mut self, command: Command) -> Result<()> {
        if let Command::ServingStatus { key, lookup, completion } = command {
            let storage = Arc::clone(&self.resolve.storage);
            let status = async {
                let serving = self.serving.as_ref().ok_or_else(serving::unavailable)?;
                let mut admission = self.pressure.admit_read()?;
                match lookup {
                    serving::ReceiptLookup::Status(scope) => serving.status(&key, scope.as_ref(), &storage, &mut admission).await,
                    serving::ReceiptLookup::ExactRequest { scope, fingerprint } =>
                        serving.recover_exact(&key, scope.as_ref(), fingerprint, &storage, &mut admission).await,
                    serving::ReceiptLookup::InstalledCustody(basis) =>
                        serving.installed_custody_receipt(&key, basis, &storage, &mut admission).await,
                }
            }.await;
            let _ = completion.send(status);
            return Ok(());
        }
        let waiting_for_checkpoint = self.waiting_for_checkpoint()
            || self.placed_slot.is_some() || self.serving_holds_source();
        let Some(leader) = &mut self.leader else { command.fail(term_ended()); return Ok(()); };
        if leader.term != command.term() { command.fail(term_ended()); return Ok(()); }
        if waiting_for_checkpoint || !leader.accepting_commands() { leader.deferred_commands.push_back(command); return Ok(()); }
        match command {
            Command::ServingStatus { .. } => unreachable!("handled before checking the writer term"),
            Command::ServingValidate { request, completion, .. } => {
                let storage = Arc::clone(&self.resolve.storage);
                let now = (self.clock)();
                let receipt = async {
                    let serving = self.serving.as_ref().ok_or_else(serving::unavailable)?;
                    let mut admission = self.pressure.admit_read()?;
                    serving.validate(request, now, &storage, &mut admission).await
                }.await;
                let _ = completion.send(receipt);
                Ok(())
            }
            Command::Publish { publication, completion, .. } => self.enqueue_publication(publication, completion),
            Command::Remove { removed, completion, .. } => self.enqueue_removed(removed, completion),
            Command::Retire { batch, completion, .. } => {
                let value = self.partition.value();
                if batch.tables().iter().any(|table| value.table_catalog().entry(table).is_none()) {
                    let _ = completion.send(Err(Anomaly::incorrect(
                        "rtdb.replication/unregistered-table-retirement",
                        "A retirement must name tables registered in the applied catalog",
                    )));
                    return Ok(());
                }
                leader.retirement = Some(leader.enqueue_kernel(
                    ChainedBody::DropTables(batch), Some(completion), &self.resolve.memory,
                )?);
                Ok(())
            }
            Command::External { mut writer, system_time, token, completion, .. } => {
                if !self.config.external_source {
                    let _ = completion.send(Err(Anomaly::incorrect("xtdb/not-external-source", "External writes require an external-source database")));
                    return Ok(());
                }
                let durable = self.partition.snapshot();
                let mut resolver = leader.resolver.take().ok_or_else(|| invalid("External resolution has no idle resolver"))?;
                let reservation = leader.appender.reserve()?;
                let at = reservation.pos();
                let context = Arc::clone(&self.resolve);
                let clock = Arc::clone(&self.clock);
                leader.resolution = Some(Resolution { reservation, completion: Completion(Some(completion)), direct_admission: None, interactive: None, future: Box::pin(async move {
                    let result = resolver.resolve_external(durable, at, clock(), system_time, token, writer.as_mut(), &context).await;
                    (resolver, result)
                }) });
                Ok(())
            }
        }
    }
}

fn invalid(message: impl Into<String>) -> Anomaly { Anomaly::fault("rtdb.replication/invalid-transition", message) }
#[cfg(test)]
#[path = "tests.rs"]
mod tests;
