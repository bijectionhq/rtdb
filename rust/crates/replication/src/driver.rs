use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::future::BoxFuture;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_format::{catalog::{BlockCatalog, legacy_table_ref}, database::proto::DatabaseConfig, envelope::{ReplicaBody, ReplicaEnvelope, SourceBody, SourceMessage}, keys::TrieKey, log::proto::{self, resolved_tx::DbOp}};
use rtdb_index::{CatalogCut, CatalogTrie, PartitionState, PreparedSearchDelta, SearchDelta, ServingSearch, Snapshot, StagedWrite};
use rtdb_storage::{Error as StorageError, IoRegion, ObjectKey, ObjectStore, log::{AppendCapacity, LogOffset, LogRecord, ReplayHead}, object_store::ReadReservation};
use rtdb_tx::{ResolveContext, ResolvedTx, SourceTransaction, TransactionResult, TransactionWriter, TxResolver, WriterPublication};
use rtdb_types::{Anomaly, AnomalyCategory, BlockIndex, EventOp, PlacedReservation, PlacedTerminal, ReplicaPosition, Result, SourcePosition, TableRef, Term, TermSequence, Timestamp, TransactionKey, TxId};
#[cfg(feature = "checkpoint-bench")]
use rtdb_types::write_path_trace;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

use crate::promotion::{replica_read_is_empty, should_start_claim};
use crate::{BlockCycle, BlockStore, FlushTimer, PartitionLogs, PendingBlock, ProgressMonitor, PublishedCheckpoint, PublishedPrimaryReset, RecoveredPartition, ReplicaMetadata, ReplicaRecord, TermFence, Verdict};
use crate::admission::AdmittedReplica;
use crate::appender::{Applied, AppenderHandle, CommitLagBasis, PendingWrite, PreparedInteractivePublication, ReplicaAppender, WriteBody, complete_record, join_error, now};
use crate::blocks::{RecoveredBlockConfirmation, checkpoint_digest, matches_catalog_boundary, matches_confirmation, validate_uploaded_root};
use crate::checkpoint_bench::Mark;
#[cfg(feature = "checkpoint-bench")]
use crate::checkpoint_bench::{AppendTiming, WritingWindow};
use crate::logs::{APPEND_CAPACITY, DecodedReplica, PartitionReplay, STRICT_DISPATCH_CUTOFF, STRICT_DISPATCH_UNAVAILABLE, replica_decode_bound};
use crate::progress::{AppliedTransaction, DriverRestart, stopped, term_ended};
use crate::readback_identity::{TransactionEvent, matching_present_integer, own_readback_term, readback_matches_transaction, transaction_completion};
use crate::applied_prefix::AppliedPrefix;
use crate::recovery_promotion::publish_installed_prefix;
use crate::state::fail_pending;
use crate::serving::{self, NativeRequest, NativeServing, NativeServingAuthority, NativeServingHandle, ServingCheckpointSeal, SourceRequest};
use crate::checkpoint_admin::{PinControl, ReleaseControl};
use crate::checkpoint_preparation::CheckpointPreparer;
use rtdb_tx::transact::{Erasure, Outcome as ServingOutcome, Receipt as ServingReceipt};
use crate::default_erasure::{self, AppliedErasure, DefaultErasure, ErasureCut};

mod ack;
mod apply;
mod catalog_apply;
mod claim;
mod db_op;
mod erasure;
mod external_checkpoint;
mod fork;
mod intake;
mod kafka_fold;
mod recovery;
mod source_cursor;
mod replay_frame;
mod writer_session;

use ack::readback_mismatch;
pub(crate) use apply::stale_replica_body;
use catalog_apply::{accept_artefacts, admit_search_intents, trie_removal_unconfirmed};
pub(crate) use catalog_apply::{additions, artefact_entries};
use db_op::check_db_op;
pub use db_op::DatabaseEffects;
use erasure::first_write_erasure;

/// Supplies UTC timestamps in Unix microseconds for replication.
/// The driver, term appender and cloned handles can sample it concurrently.
pub type ReplicationClock = Arc<dyn Fn() -> Timestamp + Send + Sync>;

// The deployed clocks use the same UTC uncertainty budget as Multi.
const SERVING_CLOCK_UNCERTAINTY_MICROS: i64 = 250_000;

#[async_trait]
pub trait ServingSearchBuilder: Send + Sync {
    async fn prepare(&self, snapshot: Snapshot, cancellation: &CancellationToken) -> Result<Option<ServingSearch>>;

    fn journals_deltas(&self) -> bool { false }

    async fn prepare_delta(&self, _snapshot: Snapshot, _write: Arc<StagedWrite>, _cancellation: &CancellationToken) -> Result<Option<PreparedSearchDelta>> { Ok(None) }

    async fn install_delta(&self, snapshot: Snapshot, _write: &StagedWrite, _delta: Option<SearchDelta>,
        cancellation: &CancellationToken) -> Result<Option<ServingSearch>> {
        self.prepare(snapshot, cancellation).await
    }

    async fn seal(&self, value: &Arc<rtdb_index::PartitionValue>, table: &TableRef, trie: &TrieKey,
        file: &std::path::Path, size: u64, cancellation: &CancellationToken) -> Result<Vec<proto::ArtefactRecord>>;
}

#[derive(Clone, Debug)]
pub struct ReplicationConfig {
    pub enabled: bool,
    pub may_lead: bool,
    pub external_source: bool,
    pub skipped_transactions: BTreeSet<SourcePosition>,
    pub rows_per_block: u64,
    pub deferred_checkpoints: bool,
    pub hosted_deferred_checkpoints: bool,
    pub assertion_interval: Duration,
    pub flush_timeout: Duration,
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
    /// The reference's `IndexerConfig` defaults, which the server configuration also falls back to.
    pub const DEFAULT_ROWS_PER_BLOCK: u64 = 102_400;
    pub const DEFAULT_FLUSH_TIMEOUT: Duration = Duration::from_secs(15 * 60);

    /// The reference's node identity default without `XTDB_NODE_ID`, which the server configuration reads: the first group of a random UUID.
    pub fn default_node_id() -> String {
        uuid::Uuid::new_v4().to_string().split('-').next().unwrap_or_default().to_owned()
    }
}
impl Default for ReplicationConfig {
    fn default() -> Self {
        Self { enabled: true, may_lead: true, external_source: false, skipped_transactions: BTreeSet::new(), rows_per_block: Self::DEFAULT_ROWS_PER_BLOCK, deferred_checkpoints: false, hosted_deferred_checkpoints: false, assertion_interval: Duration::from_millis(100), flush_timeout: Self::DEFAULT_FLUSH_TIMEOUT,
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
    pub open_block: BlockIndex,
    pub adopted_block: Option<Arc<BlockCatalog>>,
    pub first_erasure: Option<CommittedErasure>,
    pub promotion_failure: Option<Anomaly>,
    pub last_block_upload_epoch_seconds: i64,
    pub memory_block_cuts: u64,
    pub interactive_ready: bool,
}

#[derive(Clone)]
pub struct ReplicationHandle {
    logs: Arc<PartitionLogs>, progress: Arc<ProgressMonitor>, status: watch::Receiver<DriverStatus>,
    commands: mpsc::Sender<Command>, cancellation: CancellationToken, clock: ReplicationClock,
    partition: Arc<PartitionState>,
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
    pub async fn submit_source(&self, message: &SourceMessage, timestamp: Timestamp) -> Result<SourcePosition> {
        if self.cancellation.is_cancelled() { return Err(stopped()); }
        self.logs.require_data_intake()?;
        self.logs.append_source(message, timestamp).await
    }
    /// The payload includes its format header; its `Bytes` owner retains the producer's reservation through durability.
    pub async fn submit_source_encoded(&self, payload: Bytes, timestamp: Timestamp) -> Result<SourcePosition> {
        if self.cancellation.is_cancelled() { return Err(stopped()); }
        self.logs.require_data_intake()?;
        self.logs.append_source_encoded(payload, timestamp).await
    }
    pub async fn submit_source_interactive(&self, request: SourceTransaction, timestamp: Timestamp) -> Result<SourcePosition> {
        if self.cancellation.is_cancelled() { return Err(stopped()); }
        if !self.status.borrow().interactive_ready {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/interactive-receipt", "The writer is preparing its interactive receipt clock"));
        }
        self.logs.require_data_intake()?;
        self.logs.append_source_interactive(request, timestamp).await
    }
    pub async fn await_tx(&self, id: TxId, cancellation: &CancellationToken) -> Result<Option<Arc<TransactionResult>>> { self.progress.await_tx(id, cancellation).await }
    pub async fn await_source(&self, position: SourcePosition, cancellation: &CancellationToken) -> Result<()> { self.progress.await_source(position, cancellation).await }
    pub(crate) fn serving_partition(&self) -> Option<Snapshot> {
        self.partition.current_published_snapshot()
    }
    pub(crate) async fn serving_barrier(&self, cancellation: &CancellationToken) -> Result<()> {
        let required = self.logs.latest_replica_position()?;
        let mut status = self.watch_status();
        let reached = cancellation.run_until_cancelled(status.wait_for(|status| {
            status.role == Role::Stopped || status.installed.is_some_and(|prefix| prefix.replica >= required)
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
    pub async fn flush(&self) -> Result<SourcePosition> {
        let expected = self.partition.value().table_catalog().block_index().map_or(-1, |block| block.0);
        self.submit_source(&SourceMessage::Protobuf(SourceBody::FlushBlock(proto::FlushBlock { expected_block_idx: Some(expected) })), (self.clock)()).await
    }
    /// Cancels the owned driver; the node must join `ReplicationDriver::run` before releasing its dependencies.
    pub fn shutdown(&self) { self.cancellation.cancel(); }
    pub async fn publish_compaction(&self, message: proto::TriesAdded, cancellation: &CancellationToken) -> Result<SourcePosition> {
        let expected = crate::fact_history::needs_census(&message).then(|| additions(&message.tries)).transpose()?;
        let position = self.submit_source(&SourceMessage::Protobuf(SourceBody::TriesAdded(message)), (self.clock)()).await?;
        self.await_source(position, cancellation).await?;
        if let Some(expected) = expected {
            let installed = self.partition.value();
            for (table, tries) in expected.into_iter().filter(|(table, _)| TableRef::owned_schema(&table.schema)) {
                if tries.iter().any(|trie| installed.trie_catalog().trie(&table, &trie.key)
                    .is_none_or(|installed| installed.data_file_size != trie.data_file_size || installed.published_files != trie.published_files))
                {
                    return Err(crate::fact_history::uncovered("The receiver retained the preceding FactStore history"));
                }
            }
        }
        Ok(position)
    }
    /// Returns once this node has applied the message; an entry the leader did not accept is recorded on no trie.
    pub async fn publish_artefacts(&self, message: proto::ArtefactsAdded, cancellation: &CancellationToken) -> Result<SourcePosition> {
        let position = self.submit_source(&SourceMessage::Protobuf(SourceBody::ArtefactsAdded(message)), (self.clock)()).await?;
        self.await_source(position, cancellation).await?;
        Ok(position)
    }
    /// Returns once this node has applied the removal.
    pub async fn remove_artefacts(&self, message: proto::ArtefactsRemoved, cancellation: &CancellationToken) -> Result<SourcePosition> {
        self.remove_artefacts_retaining(message, cancellation, None).await
    }
    /// Retains the supplied recovery gate through source append.
    pub async fn remove_artefacts_retaining(&self, message: proto::ArtefactsRemoved, cancellation: &CancellationToken,
        recovery_gate: Option<Arc<dyn Send + Sync>>) -> Result<SourcePosition> {
        let source = SourceMessage::Protobuf(SourceBody::ArtefactsRemoved(message));
        let append = self.submit_source(&source, (self.clock)());
        // Block adoption can share the recovery gate before this source position can apply.
        let position = match recovery_gate {
            Some(gate) => IoRegion::retaining(gate, append).await?,
            None => append.await?,
        };
        self.await_source(position, cancellation).await?;
        Ok(position)
    }
}
/// The applied resume token that this term can recover from its synced local history.
pub struct RecoverableExternalToken(Arc<[u8]>);

impl RecoverableExternalToken {
    pub fn as_bytes(&self) -> &[u8] { &self.0 }
}

#[derive(Clone)]
pub struct TermHandle { handle: ReplicationHandle, term: Term }
impl TermHandle {
    pub(crate) async fn pin_checkpoint(&self, pin: PinControl, cancellation: &CancellationToken) -> Result<()> {
        let (completion, receipt) = oneshot::channel();
        cancellation.run_until_cancelled(self.handle.commands.send(Command::PinCheckpoint { term: self.term, pin, completion }))
            .await.ok_or_else(serving::interrupted)?.map_err(|_| term_ended())?;
        match cancellation.run_until_cancelled(receipt).await.ok_or_else(serving::interrupted)?.map_err(|_| term_ended())?? {
            Applied::Control => Ok(()),
            _ => Err(invalid("A checkpoint pin received a different replica result")),
        }
    }

    pub(crate) async fn release_checkpoint(&self, release: ReleaseControl, cancellation: &CancellationToken) -> Result<()> {
        let (completion, receipt) = oneshot::channel();
        cancellation.run_until_cancelled(self.handle.commands.send(Command::ReleaseCheckpoint { term: self.term, release, completion }))
            .await.ok_or_else(serving::interrupted)?.map_err(|_| term_ended())?;
        match cancellation.run_until_cancelled(receipt).await.ok_or_else(serving::interrupted)?.map_err(|_| term_ended())?? {
            Applied::Control => Ok(()),
            _ => Err(invalid("A checkpoint release received a different replica result")),
        }
    }

    pub fn term(&self) -> Term { self.term }
    /// The applied resume token covered by the store and the retained durable journal.
    pub fn recoverable_external_token(&self) -> Option<RecoverableExternalToken> {
        if self.handle.logs.retains_recovery_history() && self.handle.status.borrow().role == Role::Leading(self.term) {
            self.handle.progress.current().external_token.map(RecoverableExternalToken)
        } else {
            None
        }
    }
    /// Obtains the adopted source token only once the hosted recovery owner has installed its root.
    /// A journal that cannot say whether it confirms the root raises its error rather than reporting no token.
    pub async fn recoverable_external_checkpoint(&self) -> Result<Option<RecoverableExternalToken>> {
        let catalog = {
            let status = self.handle.status.borrow();
            if status.role != Role::Leading(self.term) { return Ok(None); }
            let Some(catalog) = status.adopted_block.clone() else { return Ok(None); };
            catalog
        };
        let Some(bytes) = catalog.external_source_token() else { return Ok(None); };
        if !self.handle.logs.confirms_recovery_checkpoint(&catalog).await?
            || self.handle.status.borrow().role != Role::Leading(self.term)
        {
            return Ok(None);
        }
        Ok(Some(RecoverableExternalToken(Arc::from(bytes))))
    }

    /// Replaces a quiescent catalog and returns after its new block has been adopted in this term.
    /// The caller must exclusively operate the database with compaction and GC disabled.
    /// A failed receipt never permits deletion of the old catalog's files.
    pub async fn reset_compactor(&self, primary: PublishedPrimaryReset, reservations: Arc<[Arc<MemoryReservation>]>,
    ) -> Result<BlockIndex> {
        if !Arc::ptr_eq(&self.handle.logs, &primary.source) {
            return Err(invalid("The reset primary belongs to another journal"));
        }
        let (completion, receiver) = oneshot::channel();
        self.handle.commands.send(Command::ResetCompactor { term: self.term, primary, reservations, completion })
            .await.map_err(|_| term_ended())?;
        receiver.await.map_err(|_| term_ended())?
    }
    pub async fn publish_deletions(&self, table: TableRef, keys: Vec<TrieKey>) -> Result<ReplicaPosition> {
        let (sender, receiver) = oneshot::channel();
        self.handle.commands.send(Command::Delete { term: self.term, table, keys, completion: sender }).await.map_err(|_| term_ended())?;
        match receiver.await.map_err(|_| term_ended())?? {
            Applied::TrieRemoval(position) => Ok(position),
            Applied::Transaction(_) | Applied::Control => Err(invalid("Deletion received a different result")),
        }
    }
    /// Returns once this term's installed prefix applies the retirement (trie-cat.allium: RetireTable).
    pub async fn publish_retirements(&self, tables: Vec<TableRef>, as_of: Timestamp) -> Result<()> {
        let (sender, receiver) = oneshot::channel();
        self.handle.commands.send(Command::Retire { term: self.term, tables, as_of, completion: sender }).await.map_err(|_| term_ended())?;
        match receiver.await.map_err(|_| term_ended())?? {
            Applied::Control => Ok(()),
            Applied::Transaction(_) | Applied::TrieRemoval(_) => Err(invalid("Table retirement received a different result")),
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
            Applied::Control | Applied::TrieRemoval(_) => Err(invalid("External transaction received a control result")),
        }
    }

}

enum Command {
    PinCheckpoint { term: Term, pin: PinControl, completion: oneshot::Sender<Result<Applied>> },
    ReleaseCheckpoint { term: Term, release: ReleaseControl, completion: oneshot::Sender<Result<Applied>> },
    ServingValidate { term: Term, request: NativeRequest, completion: serving::Completion },
    ServingStatus { key: Vec<u8>, lookup: serving::ReceiptLookup, completion: serving::Completion },
    ResetCompactor { term: Term, primary: PublishedPrimaryReset, reservations: Arc<[Arc<MemoryReservation>]>, completion: oneshot::Sender<Result<BlockIndex>> },
    Delete { term: Term, table: TableRef, keys: Vec<TrieKey>, completion: oneshot::Sender<Result<Applied>> },
    Retire { term: Term, tables: Vec<TableRef>, as_of: Timestamp, completion: oneshot::Sender<Result<Applied>> },
    External { term: Term, writer: Box<dyn TransactionWriter>, system_time: Option<Timestamp>, token: Option<Vec<u8>>, completion: oneshot::Sender<Result<Applied>> },
}
impl Command {
    fn term(&self) -> Term { match self { Self::Delete { term, .. } | Self::Retire { term, .. } | Self::External { term, .. } | Self::ResetCompactor { term, .. } | Self::ServingValidate { term, .. } | Self::PinCheckpoint { term, .. } | Self::ReleaseCheckpoint { term, .. } => *term, Self::ServingStatus { .. } => Term(0) } }
    fn fail(self, error: Anomaly) {
        match self {
            Self::Delete { completion, .. } | Self::Retire { completion, .. } | Self::External { completion, .. } | Self::PinCheckpoint { completion, .. } | Self::ReleaseCheckpoint { completion, .. } => { let _ = completion.send(Err(error)); }
            Self::ResetCompactor { completion, .. } => { let _ = completion.send(Err(error)); }
            Self::ServingValidate { completion, .. } => { let _ = completion.send(Err(serving::interrupted())); }
            Self::ServingStatus { completion, .. } => { let _ = completion.send(Err(error)); }
        }
    }
}

struct CompactorReset {
    block: BlockIndex,
    completion: Option<oneshot::Sender<Result<BlockIndex>>>,
    _reservations: Arc<[Arc<rtdb_columnar::MemoryReservation>]>,
}
impl CompactorReset {
    fn complete(mut self) { if let Some(completion) = self.completion.take() { let _ = completion.send(Ok(self.block)); } }
}
impl Drop for CompactorReset { fn drop(&mut self) { if let Some(completion) = self.completion.take() { let _ = completion.send(Err(term_ended())); } } }

type Poll = BoxFuture<'static, (PartitionReplay, Result<Option<ReplayHead>>)>;
struct SelectedRecord { raw: LogRecord, decode_reservation: Arc<MemoryReservation> }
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
async fn read_replay_head(tail: &mut PartitionReplay, head: ReplayHead, memory: &Arc<MemoryBudget>, decode_bound: fn(usize) -> Result<usize>, cancellation: &CancellationToken) -> Result<Option<SelectedRecord>> {
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => Ok(None),
        result = async {
            let raw_reservation = memory.reserve(head.allocation_bound)?;
            let decode_reservation = memory.reserve(decode_bound(head.payload_len)?)?;
            let raw = tail.read_head(head, ReadReservation::new(head.allocation_bound, raw_reservation)).await?;
            if raw.metadata != head.metadata || raw.payload.len() != head.payload_len {
                return Err(invalid("Log tail changed its prepared replay record"));
            }
            Ok(SelectedRecord { raw, decode_reservation })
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
    observed: Option<ReplicaPosition>,
}
async fn pending_claim(claim: &mut Option<Claim>) -> Result<crate::ReplicaMetadata> {
    match claim { Some(claim) => claim.future.as_mut().await, None => futures::future::pending().await }
}
struct Resolution {
    future: BoxFuture<'static, (TxResolver, Result<Arc<ResolvedTx>>)>,
    completion: Completion,
    direct_admission: Option<PlacedReservation>,
    interactive: Option<Arc<OnceLock<PreparedInteractivePublication>>>,
}
enum Production {
    Writing(
        std::time::Instant,
        BoxFuture<'static, Result<CheckpointOutput>>,
    ),
    Appending(
        std::time::Instant,
        BoxFuture<'static, Result<ReplicaMetadata>>,
        Option<ServingCheckpointSeal>,
    ),
    AwaitingReadback(ReplicaMetadata, Option<ServingCheckpointSeal>),
}
enum ProductionResult {
    Written(std::time::Instant, Result<CheckpointOutput>),
    Appended(
        std::time::Instant,
        Result<ReplicaMetadata>,
        Option<ServingCheckpointSeal>,
    ),
}
struct CheckpointOutput {
    block: crate::ProducedBlock,
    loaded: Option<crate::state::LoadedBlock>,
    seal: Option<ServingCheckpointSeal>,
    #[cfg(feature = "checkpoint-bench")]
    timing: WritingWindow,
}
async fn pending_resolution(resolution: &mut Option<Resolution>) -> (TxResolver, Result<Arc<ResolvedTx>>) {
    match resolution { Some(resolution) => resolution.future.as_mut().await, None => futures::future::pending().await }
}
async fn pending_production(production: &mut Option<Production>) -> ProductionResult {
    match production {
        Some(Production::Writing(started, future)) => ProductionResult::Written(*started, future.as_mut().await),
        Some(Production::Appending(started, future, seal)) => ProductionResult::Appended(*started, future.as_mut().await, seal.take()),
        Some(Production::AwaitingReadback(..)) | None => futures::future::pending().await,
    }
}

struct LeaderState {
    term: Term, resolver: Option<TxResolver>, resolution: Option<Resolution>, production: Option<Production>, confirmed: bool,
    checkpoint_preparer: Option<CheckpointPreparer>,
    recovery_write: Option<Arc<PendingWrite>>,
    held: VecDeque<AdmittedReplica>, held_bytes: usize, cycle: BlockCycle, pending: VecDeque<Arc<PendingWrite>>,
    source_tail: Option<PartitionReplay>, source_poll: Option<Poll>, source_head: Option<ReplayHead>,
    waiting_strict_source: Option<StrictSource>,
    awaiting_placed: Option<SourceInput>,
    settling_placed: bool,
    appender: AppenderHandle, job: Option<JoinHandle<Result<()>>>, cancellation: CancellationToken,
    deferred_commands: VecDeque<Command>,
    compactor_reset: Option<CompactorReset>,
    trie_removals: Vec<AppliedTrieRemoval>,
    /// The last source record of the batch being resolved: the source tip when its first record began resolving.
    /// As upstream's `SourceLogProcessor` resolves a poll batch in one go, the batch's records resolve back to back,
    /// and the records read back meanwhile wait until it has been resolved.
    source_batch_end: Option<SourcePosition>,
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
    DeferredFlush(SourcePosition),
    Compaction {
        position: SourcePosition,
        log_time: Timestamp,
        message: proto::TriesAdded,
        _decode_charge: Arc<MemoryReservation>,
    },
}

enum SourceWork {
    /// The decoded transaction, and its operations stream as it arrived, which a crash log copies.
    Resolve(SourceTransaction, Option<Bytes>),
    Skip(SourceMessage),
    Fence,
}

struct AppliedTrieRemoval {
    sequence: TermSequence,
    position: ReplicaPosition,
    deletions: BTreeMap<TableRef, BTreeSet<TrieKey>>,
    _record: AdmittedReplica,
}
impl LeaderState {
    fn resolver(&self) -> Result<&TxResolver> { self.resolver.as_ref().ok_or_else(|| invalid("Resolver is owned by an in-flight transaction")) }
    fn resolver_mut(&mut self) -> Result<&mut TxResolver> { self.resolver.as_mut().ok_or_else(|| invalid("Resolver is owned by an in-flight transaction")) }
    fn can_poll_source(&self) -> bool {
        self.recovery_write.is_none() && self.cycle.accepting() && !self.pending_strict_write()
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
    fn drained_for_strict_source(&self) -> bool { self.pending.is_empty() && self.production.is_none() }
    fn ready_source(&self) -> bool {
        self.accepting() && if self.waiting_strict_source.is_some() {
            self.drained_for_strict_source()
        } else {
            self.source_head.is_some()
        }
    }
    fn accepting_commands(&self) -> bool { self.accepting() && self.waiting_strict_source.is_none() }
    fn pending_serving_at(&self, sequence: Option<TermSequence>) -> Option<&proto::NoOp> {
        let sequence = sequence?;
        self.pending.iter().find_map(|write| {
            let WriteBody::Message(ReplicaBody::NoOp(message)) = &write.body else { return None; };
            (message.serving_record.is_some() && write.sequence() == Some(sequence)).then_some(message)
        })
    }
    fn pending_tx_at(&self, sequence: Option<TermSequence>) -> Option<(&Arc<PendingWrite>, &Arc<ResolvedTx>)> {
        self.pending.iter().find_map(|pending| {
            let WriteBody::Resolved(tx, _) = &pending.body else { return None; };
            let expected = pending.sequence()?;
            matching_present_integer(sequence.map(|sequence| sequence.0), expected.0).then_some((pending, tx))
        })
    }
    fn enqueue(&mut self, body: WriteBody, block: BlockIndex, completion: Option<oneshot::Sender<Result<Applied>>>, memory: &Arc<MemoryBudget>) -> Result<()> {
        let write = PendingWrite::new(body, block, completion, memory)?;
        self.appender.enqueue(Arc::clone(&write))?;
        self.pending.push_back(write);
        Ok(())
    }
}

pub struct ReplicationDriver {
    config: ReplicationConfig, logs: Arc<PartitionLogs>, blocks: Arc<BlockStore>, partition: Arc<PartitionState>, progress: Arc<ProgressMonitor>,
    restart: Option<Arc<DriverRestart>>,
    resolve: Arc<ResolveContext>, effects: Arc<dyn DatabaseEffects>, cancellation: CancellationToken, clock: ReplicationClock,
    serving_search: Option<Arc<dyn ServingSearchBuilder>>,
    serving: Option<NativeServing>,
    collect_serving_checkpoints: bool,
    default_erasure: Option<DefaultErasure>,
    default_erasure_read_fence: Option<Arc<dyn crate::DefaultErasureReadFence>>,
    local_erasure_read_fence: Option<Arc<crate::LocalDefaultErasureReadFence>>,
    default_erasure_grant_micros: Option<u64>,
    recovered_confirmation: Option<RecoveredBlockConfirmation>,
    compaction_replay_cutoff: Option<ReplicaPosition>,
    track_catalog_cut: bool,
    recognized_prefix: bool,
    applied_prefix: AppliedPrefix,
    installed: Option<InstalledPrefix>,
    first_erasure: Option<CommittedErasure>,
    historical_confirmations: VecDeque<RecoveredBlockConfirmation>,
    fence: TermFence, read_position: ReplicaPosition, pending_block: Option<PendingBlock>, claim: Option<ReplicaPosition>, claiming: Option<Claim>,
    replica_tail: Option<PartitionReplay>, replica_poll: Option<Poll>, replica_head: Option<ReplayHead>,
    leader: Option<LeaderState>, commands: mpsc::Receiver<Command>, status: watch::Sender<DriverStatus>, flush_timer: FlushTimer,
    required_append_bytes: Option<u64>,
    deferred_cut: bool,
    placed_slot: Option<OrderedPlaced>,
}

#[derive(Clone, Copy)]
struct OrderedPlaced {
    reservation: PlacedReservation,
    term: Term,
    reserved_at: ReplicaPosition,
}
impl ReplicationDriver {
    pub fn new(config: ReplicationConfig, logs: Arc<PartitionLogs>, blocks: Arc<BlockStore>, recovered: RecoveredPartition, progress: Arc<ProgressMonitor>, resolve: Arc<ResolveContext>, effects: Arc<dyn DatabaseEffects>, cancellation: CancellationToken) -> Result<(ReplicationHandle, Self)> {
        Self::new_with_clock(config, logs, blocks, recovered, progress, resolve, effects, cancellation, Arc::new(now))
    }

    /// Uses the supplied clock for replica writes, default external transaction time candidates, maintenance writes and flush deadlines.
    /// The clock is sampled during construction and when recording block upload time.
    /// Source submissions accept caller timestamps, and log providers determine the timestamps in records.
    /// Returns a handle and an idle driver after checking configuration, recovered progress, log boundaries and memory admission.
    pub fn new_with_clock(
        config: ReplicationConfig, logs: Arc<PartitionLogs>, blocks: Arc<BlockStore>, mut recovered: RecoveredPartition,
        progress: Arc<ProgressMonitor>, resolve: Arc<ResolveContext>, effects: Arc<dyn DatabaseEffects>,
        cancellation: CancellationToken, clock: ReplicationClock,
    ) -> Result<(ReplicationHandle, Self)> {
        if config.assertion_interval.is_zero() || config.pending_block_records == 0 || config.pending_block_bytes == 0 { return Err(invalid("Replication intervals and pending-block limits must be positive")); }
        let applied = progress.current();
        if applied.tx_key != recovered.progress.tx_key || applied.source_position != recovered.progress.source_position || applied.external_token != recovered.progress.external_token {
            return Err(invalid("Progress monitor does not describe the recovered partition"));
        }
        if let Some(boundary) = recovered.block.as_ref().and_then(BlockCatalog::latest_source_position) {
            logs.validate_source_boundary(&resolve.database, boundary)?;
        }
        let read_position = recovered.replica_start(&logs)?;
        let track_catalog_cut = config.enabled && recovered.allows_catalog_cut_tracking();
        let initial = DriverStatus { role: Role::Following, highest_term: recovered.fence.highest_term(), replica_position: read_position,
            installed: None, first_erasure: None,
            open_block: recovered.partition.value().live().block_index(), adopted_block: recovered.block.clone().map(Arc::new), promotion_failure: None, last_block_upload_epoch_seconds: 0, memory_block_cuts: 0, interactive_ready: false };
        let (status, receiver) = watch::channel(initial);
        let (sender, commands) = mpsc::channel(128);
        let handle = ReplicationHandle { logs: Arc::clone(&logs), progress: Arc::clone(&progress), status: receiver, commands: sender, cancellation: cancellation.clone(), clock: Arc::clone(&clock), partition: Arc::clone(&recovered.partition) };
        let persisted_tx = recovered.block.as_ref().and_then(BlockCatalog::latest_completed_tx).map(|key| key.tx_id);
        let flush_timer = FlushTimer::new(now(), persisted_tx, config.flush_timeout)?;
        let recovered_confirmation = if config.enabled && config.may_lead {
            recovered.confirmation(logs.replica_epoch, logs.storage_version, logs.storage_epoch, logs.memory())?
        } else { None };
        let applied_prefix = AppliedPrefix::at(read_position.0);
        let replica_tail = recovered.take_replay_tail(&logs, read_position)?;
        let restart = if config.enabled { progress.prepare_driver_restart() } else { None };
        Ok((handle, Self { config, logs, blocks, partition: recovered.partition, progress, restart, resolve, effects, cancellation, clock, recovered_confirmation, compaction_replay_cutoff: recovered.compaction_replay_cutoff, track_catalog_cut, recognized_prefix: true, applied_prefix, installed: None, first_erasure: None, historical_confirmations: VecDeque::new(), fence: recovered.fence,
            read_position, pending_block: None, claim: None, claiming: None, replica_tail, replica_poll: None, replica_head: None, leader: None, commands, status, flush_timer, serving_search: None, serving: None, collect_serving_checkpoints: false, default_erasure: None, default_erasure_read_fence: None, local_erasure_read_fence: None, default_erasure_grant_micros: None, required_append_bytes: None, deferred_cut: false, placed_slot: None }))
    }

    pub fn with_serving_search(mut self, builder: Arc<dyn ServingSearchBuilder>) -> Self {
        self.serving_search = Some(builder);
        self
    }

    pub async fn attach_native_serving(&mut self, replication: ReplicationHandle, authority: NativeServingAuthority, collect_checkpoints: bool) -> Result<NativeServingHandle> {
        if self.logs.default_erasure_kafka_topics().is_some() {
            if self.local_erasure_read_fence.is_none() || !self.config.enabled || !self.config.may_lead
                || self.config.external_source || collect_checkpoints
            {
                return Err(default_erasure::unsupported());
            }
            self.logs.source_replay(self.progress.source_position()).await?;
        }
        let block = self.status.borrow().adopted_block.clone();
        let checkpoint = match &block {
            Some(block) => authority.read_checkpoint(self.blocks.object_store(), block.as_proto().serving_checkpoint.as_deref(),
                block.as_proto().serving_checkpoint_object.as_deref()).await?,
            None => None,
        };
        if let Some(keys) = &authority.checkpoints
            && checkpoint
                .as_ref()
                .and_then(serving::NativeCheckpointImage::key_generation)
                .is_none()
        {
            let database = uuid::Uuid::from_bytes(authority.incarnation);
            keys.kms
                .create(rtdb_crypt::Generation { database, number: keys.generation })
                .await?;
        }
        let store = Arc::clone(self.resolve.storage.object_store());
        let (mut serving, view) = NativeServing::open(authority.clone(), store, checkpoint.as_ref())?;
        serving.physical_erasure = self.local_erasure_read_fence.is_some();
        if let Some(block) = &block { serving.verify_checkpoint_prefix(block)?; }
        serving.recover_classic(self.partition.snapshot(), block.as_ref().and_then(|block| block.boundary_replica_position()),
            &self.resolve.storage, &self.resolve.memory, &self.cancellation,
            self.resolve.owned_witness_scope.is_none() && !self.config.external_source,
            checkpoint.as_ref().is_some_and(NativeServing::is_shared_checkpoint),
        ).await?;
        if let Some(block) = &block {
            let selected = default_erasure::recover_rewrite(&authority, &self.blocks, &self.logs, block,
                checkpoint.as_ref(), &self.cancellation).await?;
            if serving.pending_erasure().is_some() != selected.is_some() { return Err(default_erasure::invalid()); }
            self.default_erasure = selected.map(DefaultErasure::Selected);
        }
        let source_authority = Arc::clone(&serving.source_authority);
        let source_replies = Arc::clone(&serving.source_replies);
        if !self.config.external_source && self.resolve.decision_clock.as_ref().is_some_and(|clock| clock.supports_funded_offers()) {
            serving.funded_record_limit = self.logs.replica_timed_original_append_limit().map(|limit| limit.saturating_sub(1024));
        }
        let funded_record_limit = serving.funded_record_limit;
        self.collect_serving_checkpoints = collect_checkpoints && self.logs.local_recovery_store().is_some();
        self.serving = Some(serving);
        Ok(NativeServingHandle { replication, view, authority, source_authority, source_replies, funded_record_limit,
            local_read_fence: self.local_erasure_read_fence.clone() })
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
        if self.default_erasure.is_none() {
            let Some(history) = cancellation.run_until_cancelled(self.prove_historical_confirmations()).await else { return Ok(()); };
            self.historical_confirmations = history.unwrap_or_default();
        }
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
            enum Event { ReplicaPolled(PartitionReplay, Result<Option<ReplayHead>>), Replica, SourcePolled(PartitionReplay, Result<Option<ReplayHead>>), Source, Command(Option<Command>), Deferred, Appender(Result<()>), Resolved(TxResolver, Result<Arc<ResolvedTx>>), Produced(ProductionResult), Claimed(Result<crate::ReplicaMetadata>), Capacity }
            let ready_replica = self.replica_head.is_some();
            let waiting_for_checkpoint = self.waiting_for_checkpoint();
            let checkpoint_blocks_commands = waiting_for_checkpoint || self.has_deferred_checkpoint();
            let placed_open = self.placed_slot.is_some();
            let serving_timed = self.serving_holds_checkpoint();
            let erasure_pending = self.default_erasure.is_some();
            let ready_source = self.ready_source();
            let accept_commands = self.leader.as_ref().is_none_or(|leader| {
                (!checkpoint_blocks_commands && !placed_open && !serving_timed && !erasure_pending && leader.accepting_commands())
                    || leader.deferred_commands.len() < 128
            });
            let retry_erasure = self.retry_default_erasure();
            let check_capacity = waiting_for_checkpoint && self.pending_block.is_none()
                && self.leader.as_ref().is_some_and(|leader| leader.confirmed && leader.accepting());
            let mut empty_poll = None;
            let mut empty_job = None;
            let mut empty_resolution = None;
            let mut empty_production = None;
            let (source_poll, job, resolution, production, ready_source, ready_deferred) = match self.leader.as_mut() {
                Some(leader) => {
                    let ready_deferred = !checkpoint_blocks_commands && !placed_open && !serving_timed && !erasure_pending && leader.accepting_commands()
                        && !leader.deferred_commands.is_empty();
                    (&mut leader.source_poll, &mut leader.job, &mut leader.resolution, &mut leader.production, ready_source, ready_deferred)
                }
                None => (&mut empty_poll, &mut empty_job, &mut empty_resolution, &mut empty_production, false, false),
            };
            let event = tokio::select! {
                _ = self.cancellation.cancelled() => return Ok(()),
                _ = async {}, if ready_replica => Event::Replica,
                (tail, head) = pending_poll(&mut self.replica_poll) => Event::ReplicaPolled(tail, head),
                result = pending_job(job) => Event::Appender(result),
                result = pending_claim(&mut self.claiming) => Event::Claimed(result),
                (resolver, result) = pending_resolution(resolution) => Event::Resolved(resolver, result),
                result = pending_production(production) => Event::Produced(result),
                (tail, head) = pending_poll(source_poll) => Event::SourcePolled(tail, head),
                _ = async {}, if ready_source => Event::Source,
                _ = async {}, if ready_deferred => Event::Deferred,
                command = self.commands.recv(), if accept_commands => Event::Command(command),
                _ = capacity_poll.tick(), if check_capacity || retry_erasure => Event::Capacity,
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
                Event::Produced(result) => self.production_finished(result).await?,
                Event::Claimed(result) => self.claim_finished(result).await?,
                Event::Deferred => {
                    if let Some(command) = self.leader.as_mut().and_then(|leader| leader.deferred_commands.pop_front()) { self.command(command).await?; }
                }
                Event::Command(Some(command)) => self.command(command).await?,
                Event::Command(None) => return Ok(()),
                Event::Capacity => {
                    if check_capacity && let Ok(Some(capacity)) = self.logs.available_append_capacity().await {
                        self.advance_capacity_checkpoint(capacity).await?;
                    }
                }
                Event::Appender(result) => {
                    if let Some(leader) = &mut self.leader { leader.job = None; }
                    match result {
                        Err(error) if matches!(error.code.as_str(), STRICT_DISPATCH_CUTOFF | STRICT_DISPATCH_UNAVAILABLE) => {
                            // Drop the speculative suffix before the source can be resolved again.
                            for held in self.demote().await? { self.apply_admitted(held).await?; }
                            self.start_claim()?;
                        }
                        Err(error) if error.code == APPEND_CAPACITY => {
                            let required_bytes = error.context.get("required-bytes").and_then(|value| value.as_u64())
                                .ok_or_else(|| invalid("Ordinary append refusal has no byte charge"))?;
                            // The refusal is ordered and the rejected append never entered replay.
                            // Reuse the same journal grant and rebuild the local term from its applied prefix.
                            self.logs.suspend_data(true);
                            for held in self.demote().await? { self.apply_admitted(held).await?; }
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
        self.drive_default_erasure().await?;
        self.drive_placed_slot()?;
        if !self.waiting_for_checkpoint() && self.default_erasure.is_none()
            && self.leader.as_ref().is_some_and(LeaderState::accepting_commands)
            && self.block_needs_cut()
        {
            self.cut().await?;
        } else if self.pending_block.is_none() && let Some(leader) = &mut self.leader
            && leader.cycle.accepting() && let Some(preparer) = &mut leader.checkpoint_preparer
        {
            let value = self.partition.value();
            preparer.advance(value.live(), self.config.rows_per_block, &leader.cancellation);
        }
        Ok(())
    }
    /// Returns false when cancelled.
    async fn consume_replica_batch(&mut self) -> Result<bool> {
        if self.replica_head.is_none() { return Ok(true); }
        let end = self.logs.latest_replica_position()?;
        while let Some(head) = self.replica_head {
            let tail = self.replica_tail.as_mut().ok_or_else(|| invalid("Prepared replica head has no tail"))?;
            let memory = self.leader.as_ref().and_then(|leader| leader.pending.front())
                .and_then(|write| write.interactive.as_ref()).map_or(self.logs.memory(), |prepared| &prepared.io);
            let Some(record) = read_replay_head(tail, head, memory, replica_decode_bound, &self.cancellation).await? else { return Ok(false); };
            self.replica_head = None;
            self.consume_record(record.raw, Some(record.decode_reservation)).await?;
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
    fn waiting_for_checkpoint(&self) -> bool {
        self.deferred_cut || self.required_append_bytes.is_some() || self.deferred_checkpoint_backpressured()
    }

    fn has_deferred_checkpoint(&self) -> bool {
        self.pending_block.as_ref().is_some_and(PendingBlock::is_deferred)
    }

    fn deferred_checkpoint_backpressured(&self) -> bool {
        if !self.has_deferred_checkpoint() { return false; }
        let memory = &self.resolve.memory;
        memory.available_bytes() <= (memory.limit_bytes() / 3).max(1)
            || self.leader.as_ref().is_some_and(|leader| self.block_needs_memory_cut(leader))
    }

    fn holds_replica_records(&self) -> bool {
        self.pending_block.as_ref().is_some_and(|pending| !pending.is_deferred())
    }

    fn serving_holds_checkpoint(&self) -> bool {
        self.serving.as_ref().is_some_and(NativeServing::holds_checkpoint)
    }

    async fn drive_serving_terminal(&mut self) -> Result<()> {
        if self.placed_slot.is_some() || !self.leader.as_ref().is_some_and(|leader| {
            leader.confirmed && leader.cycle.accepting() && leader.resolution.is_none()
                && leader.awaiting_placed.is_none() && !leader.settling_placed
                && !leader.pending.front().is_some_and(|pending| pending.interactive.is_some())
        }) { return Ok(()); }
        let Some(serving) = &mut self.serving else { return Ok(()); };
        let now = (self.clock)();
        let upper = Timestamp(now.0.saturating_add(SERVING_CLOCK_UNCERTAINTY_MICROS));
        let Some(message) = serving.progress_timed(upper)? else { return Ok(()); };
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        leader.cycle.resolved(1)?;
        let block = self.partition.value().live().block_index();
        leader.enqueue(WriteBody::Message(ReplicaBody::NoOp(message)), block, None, &self.resolve.memory)?;
        if self.block_needs_cut() { self.cut().await?; }
        Ok(())
    }

    fn adopted_boundary(&self) -> Option<LogOffset> {
        let partition = self.partition.value();
        let boundary = partition.table_catalog().block()?.boundary_replica_position()?;
        Some(LogOffset(boundary.after_offset(self.logs.replica_epoch)))
    }

    async fn advance_capacity_checkpoint(&mut self, capacity: AppendCapacity) -> Result<()> {
        let adopted = self.adopted_boundary();
        if let Some(required) = self.required_append_bytes
            && capacity.last_data.is_none_or(|last| adopted.is_some_and(|boundary| boundary >= last))
        {
            if capacity.available_bytes >= required {
                let tail = self.logs.source_replay(self.progress.current().source_position).await?;
                self.leader.as_mut().ok_or_else(term_ended)?.source_tail = Some(tail);
                self.required_append_bytes = None;
                self.logs.suspend_data(false);
            }
            return Ok(());
        }
        // A chosen block owns its maintenance records until its catalog is published.
        if adopted.is_none_or(|boundary| boundary <= capacity.published_through) {
            self.enqueue_checkpoint_cut()?;
        }
        Ok(())
    }

    async fn prove_historical_confirmations(&mut self) -> Result<VecDeque<RecoveredBlockConfirmation>> {
        let Some(selected) = &self.recovered_confirmation else { return Ok(VecDeque::new()); };
        let selected = &selected.catalog;
        let mut retained = self.blocks.retained_catalogs(selected, self.logs.replica_epoch, &self.cancellation).await?;
        if retained.is_empty() { return Ok(VecDeque::new()); }
        let mut first = 0;
        let mut tail = loop {
            match self.logs.replica_replay(retained[first].boundary).await {
                Ok(tail) => break tail,
                Err(rtdb_storage::Error::UnavailableLogRange { requested, first_retained })
                    if requested < first_retained && first + 1 < retained.len() => first += 1,
                Err(error) => return Err(error.into()),
            }
        };
        let anchor = &retained[first];
        let mut witness = TermFence::from_catalog(&anchor.catalog)?;
        let mut position = anchor.boundary;
        let mut next_boundary = first + 1;
        let end = selected.boundary_replica_position().ok_or_else(|| invalid("Selected checkpoint has no replica boundary"))?;
        loop {
            let head = tail.poll_head(self.config.assertion_interval.saturating_mul(10)).await?
                .ok_or_else(|| invalid("Retained replica history ended before the selected checkpoint"))?;
            let Some(selected_record) = read_replay_head(&mut tail, head, self.logs.memory(), replica_decode_bound, &self.cancellation).await? else {
                return Ok(VecDeque::new());
            };
            let next = ReplicaPosition::from_epoch_offset(self.logs.replica_epoch, selected_record.raw.metadata.offset.0)?;
            if next <= position || next > end {
                return Err(invalid("Retained replica history did not reach the selected boundary in order"));
            }
            position = next;
            let record = match self.logs.decode_readback(selected_record.raw, Some(selected_record.decode_reservation), None, None)? {
                DecodedReplica::Known(record) => {
                    let admission = witness.admit(record.envelope.term, record.envelope.term_sequence)?;
                    if admission.verdict == Verdict::Apply { Some(self.logs.resolve_oversized(record).await?) } else { None }
                }
                DecodedReplica::Unrecognized { term, sequence } => {
                    if witness.admit(term, sequence)?.verdict == Verdict::Apply {
                        return Err(invalid("Historical replica prefix contains an admitted unrecognized frame"));
                    }
                    None
                }
            };
            if position == end {
                if next_boundary != retained.len() || witness != self.fence
                    || !record.as_ref().is_some_and(|record| matches_catalog_boundary(selected, record)) {
                    return Err(invalid("Historical replica fence or checkpoint does not match startup"));
                }
                break;
            }
            if let Some(candidate) = retained.get(next_boundary).filter(|candidate| candidate.boundary <= position) {
                if !record.as_ref().is_some_and(|record| matches_catalog_boundary(&candidate.catalog, record)) {
                    return Err(invalid("Historical block catalog boundary is missing from admitted replica history"));
                }
                next_boundary += 1;
            }
            if let Some(record) = record {
                if let ReplicaBody::BlockUploaded(upload) = &record.envelope.message {
                    if let Some(candidate) = retained[first..].iter_mut().find(|candidate| {
                        candidate.boundary < position
                            && matches_confirmation(&candidate.catalog, upload, self.logs.storage_version, self.logs.storage_epoch)
                    }) {
                        validate_uploaded_root(&candidate.catalog, upload, self.logs.requires_checkpoint_digest())?;
                        candidate.confirmed = true;
                    }
                }
            }
        }
        let mut confirmations = VecDeque::new();
        for candidate in retained.into_iter().skip(first).filter(|candidate| !candidate.confirmed) {
            let confirmation = self.blocks.historical_confirmation(&candidate.catalog, self.logs.storage_version, self.logs.storage_epoch, &self.cancellation).await?;
            confirmations.push_back(confirmation);
        }
        Ok(confirmations)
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
        if !self.waiting_for_checkpoint() && self.default_erasure.is_none() && self.placed_slot.is_none() && let Some(leader) = &mut self.leader {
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
        let (promotion_failure, last_block_upload_epoch_seconds, memory_block_cuts, previous_interactive_ready) = {
            let status = self.status.borrow();
            (status.promotion_failure.clone(), status.last_block_upload_epoch_seconds, status.memory_block_cuts,
                status.role == role && status.interactive_ready)
        };
        let interactive_ready = matches!(role, Role::Leading(_)) && self.prepares_local_interactive()
            && self.leader.as_ref().and_then(|leader| leader.resolver.as_ref())
                .map_or(previous_interactive_ready, TxResolver::receipt_clock_ready);
        self.status.send_replace(DriverStatus { role, highest_term: self.fence.highest_term(), replica_position: self.read_position,
            interactive_ready, installed: self.installed, first_erasure: self.first_erasure,
            open_block: value.live().block_index(), adopted_block: value.table_catalog().block().cloned().map(Arc::new), promotion_failure, last_block_upload_epoch_seconds, memory_block_cuts });
    }
    /// From the cut to the durable append of its `BlockUploaded`, as upstream's `BlockCutter` times it.
    fn time_block_upload(&self, started: std::time::Instant) {
        if let Some(observer) = &self.resolve.execution_observer { observer.record_duration(rtdb_plan::ExecutionTimer::BlockUpload, started.elapsed()); }
    }
    fn record_block_upload(&self) {
        let upload_time = (self.clock)().0.div_euclid(1_000_000);
        self.status.send_modify(|status| status.last_block_upload_epoch_seconds = upload_time);
    }
    #[cfg(test)]
    async fn consume(&mut self, raw: LogRecord) -> Result<()> {
        self.consume_record(raw, None).await
    }
    async fn consume_record(&mut self, raw: LogRecord, decode_reservation: Option<Arc<MemoryReservation>>) -> Result<()> {
        #[cfg(feature = "checkpoint-bench")]
        let started = write_path_trace::start(&self.resolve.database);
        let position = ReplicaPosition::from_epoch_offset(self.logs.replica_epoch, raw.metadata.offset.0)?;
        if position <= self.read_position { return Err(invalid("Replica reader did not advance")); }
        if !self.applied_prefix.admit(position.0) { return Err(invalid("Replica record regressed the applied prefix")); }
        let own_term = self.leader.as_ref().map(|leader| leader.term);
        // Buffered read-back may outlive this leader and be applied as follower replay.
        let immediate = !self.holds_replica_records() && self.claim != Some(position)
            && self.leader.as_ref().is_some_and(|leader| leader.resolution.is_none());
        let decoded = {
            let expected = |sequence| own_term.and_then(|term| self.own_pending_tx_at(term, sequence))
                .and_then(|pending| pending.append_stamp()?.fingerprint);
            self.logs.decode_readback(raw, decode_reservation, own_term, immediate.then_some(&expected as &dyn Fn(_) -> _))?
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
                let (admission, record) = self.fence.admit_record(record)?;
                (term, admission, record, false)
            }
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
        let wins = self.claim == Some(position) && admission.opens_term();
        if let Some(claim) = &mut self.claiming {
            if record.is_some() && observed_term == claim.term && admission.opens_term() { claim.observed = Some(position); }
        }
        if self.claim == Some(position) { self.claim = None; }
        if self.leader.as_ref().is_some_and(|leader| lost_prefix || admission.highest_term > leader.term || admission.verdict == Verdict::Voided) {
            let held = self.demote().await?;
            for held in held { self.apply_admitted(held).await?; }
        }
        if let Some(record) = record {
            if wins { self.try_promote().await?; }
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
            if !self.confirm_recovered_block(&record).await? {
                self.apply_admitted(record).await?;
            } else {
                self.record_applied(position)?;
            }
        } else {
            self.record_applied(position)?;
        }
        self.require_transferred_debt(position)?;
        self.read_position = position;
        self.update_installed_prefix()?;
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

    fn produce_pending(&mut self) -> Result<()> {
        let pending = self.pending_block.as_ref().ok_or_else(|| invalid("Block production has no retained boundary"))?;
        let prepared = pending.prepared.clone();
        let boundary = pending.boundary.clone();
        let deferred = pending.is_deferred();
        let databases = match &pending.deferred {
            Some(scope) => scope.databases.clone(),
            None => self.effects.secondary_databases()?,
        };
        let capture = match &pending.deferred {
            Some(scope) => scope.serving.clone(),
            None => self.serving.as_ref().map(NativeServing::capture_checkpoint),
        };
        let blocks = Arc::clone(&self.blocks);
        let search = self.serving_search.clone();
        let leader = self.leader.as_mut().ok_or_else(|| invalid("Follower attempted block production"))?;
        if leader.production.is_some() { return Err(invalid("Block production is already running")); }
        let warmed = leader.checkpoint_preparer.as_mut().and_then(|preparer| preparer.take(prepared.block_index()));
        let prepared = prepared.with_live_preparation(warmed);
        let rewrite = match &self.default_erasure {
            Some(DefaultErasure::Applied(captured)) => Some(captured.clone()),
            Some(_) => return Err(default_erasure::invalid()),
            None => None,
        };
        let term = rewrite.as_ref().map_or(leader.term, |_| boundary.envelope.term);
        let serving_checkpoint = match (&mut self.serving, capture) {
            (Some(serving), Some(capture)) => Some(serving.prepare_checkpoint(term, capture)?),
            (None, None) => None,
            _ => return Err(invalid("Deferred checkpoint changed its serving state")),
        };
        let collect = self.collect_serving_checkpoints && rewrite.is_none();
        let logs = Arc::clone(&self.logs);
        let cancellation = leader.cancellation.clone();
        let started = std::time::Instant::now();
        let production_started = Mark::from_instant(started);
        let produce = async move {
            #[cfg(feature = "checkpoint-bench")]
            let polled_ns = production_started.elapsed_ns();
            let serving_checkpoint = serving_checkpoint.map(serving::ServingCheckpointBuilder::build).transpose()?;
            let seal = if collect { serving_checkpoint.as_ref().and_then(serving::ServingCheckpoint::seal_for_collection) } else { None };
            if let Some(rewrite) = rewrite {
                if !databases.is_empty() { return Err(default_erasure::unsupported()); }
                let block = rewrite.produce(&blocks, &logs, &prepared, &boundary,
                    serving_checkpoint.ok_or_else(default_erasure::unsupported)?, &cancellation).await?;
                return Ok(CheckpointOutput { block, loaded: None, seal: None,
                    #[cfg(feature = "checkpoint-bench")]
                    timing: WritingWindow { polled_ns, completed_ns: production_started.elapsed_ns() },
                });
            }
            let block = blocks.produce_with_search(&prepared, &boundary, databases, &cancellation,
                search.as_deref(), serving_checkpoint, production_started).await?;
            let loaded = if deferred {
                let loaded = blocks.read_back_produced(prepared.block_index()).await?;
                if checkpoint_digest(&loaded.0)? != checkpoint_digest(&block.catalog)? {
                    return Err(invalid("Deferred checkpoint changed before read-back"));
                }
                Some(loaded)
            } else { None };
            Ok(CheckpointOutput { block, loaded, seal,
                #[cfg(feature = "checkpoint-bench")]
                timing: WritingWindow { polled_ns, completed_ns: production_started.elapsed_ns() },
            })
        };
        let future: BoxFuture<'static, Result<CheckpointOutput>> = if deferred {
            let job = AbortOnDropHandle::new(tokio::spawn(produce));
            Box::pin(async move { job.await.map_err(join_error)? })
        } else {
            Box::pin(produce)
        };
        leader.production = Some(Production::Writing(started, future));
        Ok(())
    }
    async fn production_finished(&mut self, result: ProductionResult) -> Result<()> {
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        leader.production = None;
        let error = match &result { ProductionResult::Written(_, result) => result.as_ref().err(), ProductionResult::Appended(_, result, _) => result.as_ref().err() };
        if let Some(error) = error {
            let error = error.clone();
            if leader.confirmed { return Err(error); }
            return self.promotion_failed(error).await;
        }
        match result {
            ProductionResult::Written(started, result) => {
                let CheckpointOutput { block: produced, loaded, seal,
                    #[cfg(feature = "checkpoint-bench")]
                    timing,
                } = result?;
                #[cfg(feature = "checkpoint-bench")]
                let production_started = Mark::from_instant(started);
                #[cfg(feature = "checkpoint-bench")]
                let writing_observed_ns = production_started.elapsed_ns();
                let upload_time = (self.clock)().0.div_euclid(1_000_000);
                self.status.send_modify(|status| status.last_block_upload_epoch_seconds = upload_time);
                let pending = self.pending_block.as_mut().ok_or_else(|| invalid("Produced block has no retained boundary"))?;
                pending.loaded = loaded;
                let ReplicaBody::BlockBoundary(boundary) = &pending.boundary.envelope.message else { return Err(invalid("Pending boundary changed type")); };
                let message = ReplicaBody::BlockUploaded(proto::BlockUploaded {
                    storage_version: Some(self.logs.storage_version.0), storage_epoch: Some(self.logs.storage_epoch.0), block_index: Some(pending.block_index().0),
                    latest_processed_msg_id: boundary.latest_processed_msg_id, external_source_token: boundary.external_source_token.clone(),
                    catalog_sha256: Some(checkpoint_digest(&produced.catalog)?.to_vec()),
                    tries: produced.tries.iter().flat_map(|(table, tries)| tries.iter().map(|trie| trie.to_proto(table))).collect(),
                    naming_epoch: crate::blocks::uploaded_naming_epoch(&produced.catalog),
                });
                let write = PendingWrite::new(WriteBody::Message(message), pending.block_index(), None, &self.resolve.memory)?;
                leader.pending.push_back(Arc::clone(&write));
                let appender = leader.appender.clone();
                let block = pending.block_index();
                #[cfg(feature = "checkpoint-bench")]
                let confirmation_prepared_ns = production_started.elapsed_ns();
                leader.production = Some(Production::Appending(started, Box::pin(async move {
                    let mark = Mark::start(true);
                    let result = appender.append_durable(write).await;
                    if result.is_ok() {
                        mark.emit_replica_append(block,
                            #[cfg(feature = "checkpoint-bench")]
                            AppendTiming { writing: timing, writing_observed_ns, confirmation_prepared_ns,
                                append_polled_ns: production_started.offset_of(mark) },
                        );
                    }
                    result
                }), seal));
            }
            ProductionResult::Appended(started, result, seal) => {
                let receipt = result?;
                leader.production = Some(Production::AwaitingReadback(receipt, seal));
                self.time_block_upload(started);
            }
        }
        Ok(())
    }
    fn block_needs_cut(&self) -> bool {
        if self.pending_block.is_some() { return false; }
        let Some(leader) = &self.leader else { return false; };
        leader.cycle.is_full(self.config.rows_per_block) || self.block_needs_memory_cut(leader)
    }

    fn block_needs_memory_cut(&self, leader: &LeaderState) -> bool {
        if !leader.cycle.accepting() { return false; }
        let block = self.partition.value();
        let bytes = leader.pending.iter().fold(block.live().live_batch_bytes(), |bytes, pending| {
            match &pending.body {
                WriteBody::Resolved(tx, _) if block.live().latest_completed_tx().is_none_or(|key| tx.writes().tx_key().tx_id > key.tx_id) =>
                    bytes.saturating_add(tx.writes().retained_batch_bytes()),
                _ => bytes,
            }
        });
        let memory = &self.resolve.memory;
        leader.cycle.should_cut_for_memory(bytes, memory.available_bytes(), memory.limit_bytes())
    }

    async fn cut(&mut self) -> Result<()> {
        if self.pending_block.is_some() { return Ok(()); }
        if self.placed_slot.is_some() || self.serving_holds_checkpoint()
            || self.leader.as_ref().is_some_and(|leader| leader.awaiting_placed.is_some()) {
            self.deferred_cut = true;
            return Ok(());
        }
        if let Some(boundary) = self.adopted_boundary() {
            match self.logs.available_append_capacity().await {
                Ok(Some(capacity)) if boundary > capacity.published_through => {
                    self.deferred_cut = true;
                    return Ok(());
                }
                Err(_) => {
                    self.deferred_cut = true;
                    return Ok(());
                }
                Ok(_) => {}
            }
        }
        self.enqueue_checkpoint_cut()
    }

    fn enqueue_checkpoint_cut(&mut self) -> Result<()> {
        if self.pending_block.is_some() { return Ok(()); }
        if self.placed_slot.is_some() || self.serving_holds_checkpoint()
            || self.leader.as_ref().is_some_and(|leader| leader.awaiting_placed.is_some()) {
            return Ok(());
        }
        self.deferred_cut = false;
        let value = self.partition.value();
        let block = value.live().block_index();
        let memory_triggered = self.leader.as_ref().is_some_and(|leader| {
            !leader.cycle.is_full(self.config.rows_per_block) && self.block_needs_memory_cut(leader)
        });
        let deferred_enabled = self.config.deferred_checkpoints;
        let deferred_checkpoint = (deferred_enabled && !self.config.external_source
            && self.default_erasure.is_none()
            && self.local_erasure_read_fence.is_none() && self.default_erasure_read_fence.is_none()
            && self.serving_search.is_none()
            && self.leader.as_ref().is_some_and(|leader| leader.confirmed && leader.compactor_reset.is_none()))
            .then_some(true);
        let leader = self.leader.as_mut().ok_or_else(term_ended)?;
        leader.cycle.cut()?;
        let boundary = proto::BlockBoundary {
            block_index: Some(block.0), latest_processed_msg_id: Some(leader.resolver()?.source_position().0),
            external_source_token: leader.resolver()?.external_token().map(<[u8]>::to_vec), deferred_checkpoint,
        };
        leader.enqueue(WriteBody::Message(ReplicaBody::BlockBoundary(boundary)), block, None, &self.resolve.memory)?;
        if memory_triggered {
            self.status.send_modify(|status| status.memory_block_cuts = status.memory_block_cuts.saturating_add(1));
        }
        Ok(())
    }
    async fn flush_if_due(&mut self) -> Result<()> {
        let persisted = self.partition.value().table_catalog().block().and_then(BlockCatalog::latest_completed_tx).map(|key| key.tx_id);
        if self.default_erasure.is_none()
            && self.pending_block.is_none()
            && !self.waiting_for_checkpoint()
            && self.leader.as_ref().is_some_and(LeaderState::accepting_commands)
            && self.flush_timer.should_flush(now(), persisted)
        {
            self.cut().await?;
        }
        Ok(())
    }
    async fn command(&mut self, command: Command) -> Result<()> {
        if let Command::ServingStatus { key, lookup, completion } = command {
            let status = self.serving.as_ref().ok_or_else(serving::unavailable).and_then(|serving| match lookup {
                serving::ReceiptLookup::Status(scope) => serving.status(&key, scope.as_ref()),
                serving::ReceiptLookup::ExactRequest { scope, fingerprint } => serving.recover_exact(&key, scope.as_ref(), fingerprint),
                serving::ReceiptLookup::InstalledCustody(basis) => serving.installed_custody_receipt(&key, basis),
            });
            let _ = completion.send(status);
            return Ok(());
        }
        let waiting_for_checkpoint = self.waiting_for_checkpoint() || self.has_deferred_checkpoint()
            || self.placed_slot.is_some() || self.serving_holds_checkpoint()
            || self.default_erasure.is_some();
        let Some(leader) = &mut self.leader else { command.fail(term_ended()); return Ok(()); };
        if leader.term != command.term() { command.fail(term_ended()); return Ok(()); }
        if waiting_for_checkpoint || !leader.accepting_commands() { leader.deferred_commands.push_back(command); return Ok(()); }
        match command {
            Command::ServingStatus { .. } => unreachable!("handled before checking the writer term"),
            Command::PinCheckpoint { pin, completion, .. } => {
                let validated = (|| {
                    let serving = self.serving.as_ref().filter(|serving| serving.shares_main()).ok_or_else(serving::unavailable)?;
                    let installed = self.installed.filter(|_| leader.confirmed && self.first_erasure.is_none() && !self.config.external_source)
                        .ok_or_else(serving::unavailable)?;
                    pin.check_predecessor(serving.incarnation(), &self.logs, installed.replica, installed.source)?;
                    pin.check_lifetime((self.clock)())?;
                    pin.encode_record()
                })();
                let message = match validated { Ok(message) => message, Err(error) => { let _ = completion.send(Err(error)); return Ok(()); } };
                leader.enqueue(WriteBody::Message(ReplicaBody::NoOp(message)), self.partition.value().live().block_index(), Some(completion), &self.resolve.memory)
            }
            Command::ReleaseCheckpoint { release, completion, .. } => {
                let validated = (|| {
                    let serving = self.serving.as_ref().filter(|serving| serving.shares_main()).ok_or_else(serving::unavailable)?;
                    let installed = self.installed.filter(|_| leader.confirmed && !self.config.external_source).ok_or_else(serving::unavailable)?;
                    release.check_predecessor(serving.incarnation(), installed.replica)?;
                    release.encode_record()
                })();
                let message = match validated { Ok(message) => message, Err(error) => { let _ = completion.send(Err(error)); return Ok(()); } };
                leader.enqueue(WriteBody::Message(ReplicaBody::NoOp(message)), self.partition.value().live().block_index(), Some(completion), &self.resolve.memory)
            }
            Command::ServingValidate { request, completion, .. } => {
                let receipt = self.serving.as_ref().ok_or_else(serving::unavailable)
                    .and_then(|serving| serving.validate(request, (self.clock)()));
                let _ = completion.send(receipt);
                Ok(())
            }
            Command::ResetCompactor { primary, reservations, completion, .. } => {
                let value = self.partition.value();
                if !leader.confirmed || !leader.pending.is_empty() || self.pending_block.is_some() || leader.production.is_some() || leader.compactor_reset.is_some()
                    || value.live().block_index() != primary.block || !Arc::ptr_eq(value.trie_catalog(), &primary.expected) {
                    let _ = completion.send(Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.compactor-reset/catalog-moved", "Database changed while the reset was being prepared; prepare it again")));
                    return Ok(());
                }
                if let Err(error) = self.partition.install_reset_primary(primary.catalog, primary.target) {
                    let _ = completion.send(Err(error));
                    return Ok(());
                }
                leader.compactor_reset = Some(CompactorReset { block: primary.block, completion: Some(completion), _reservations: reservations });
                self.cut().await
            }
            Command::Delete { table, keys, completion, .. } => {
                if keys.is_empty() || (keys.iter().any(|key| key.level() == 0)
                    && !(self.resolve.storage.object_store().releases_receipt_l0() && table.stores_expiring_transaction_metadata()))
                {
                    let _ = completion.send(Err(Anomaly::incorrect("rtdb.replication/invalid-trie-removal", "The requested trie batch is empty or contains an ineligible L0 file")));
                    return Ok(());
                }
                if keys.iter().any(|key| key.level() == 0) {
                    let collection = self.partition.trie_collection();
                    let eligible: BTreeSet<_> = collection.eligible_receipt_l0(&table, Timestamp::MAX).cloned().collect();
                    if keys.iter().any(|key| key.level() == 0 && collection.current().retains_trie(&table, key)
                        && !eligible.contains(key))
                    {
                        let _ = completion.send(Err(Anomaly::incorrect("rtdb.replication/invalid-trie-removal", "A receipt L0 file still belongs to an admitted view")));
                        return Ok(());
                    }
                }
                let message = proto::TriesDeleted { table_name: Some(table.schema_and_table()), trie_keys: keys.into_iter().map(|key| key.to_string()).collect() };
                leader.enqueue(WriteBody::Message(ReplicaBody::TriesDeleted(message)), self.partition.value().live().block_index(), Some(completion), &self.resolve.memory)
            }
            Command::Retire { tables, as_of, completion, .. } => {
                if tables.is_empty() {
                    let _ = completion.send(Err(Anomaly::incorrect("rtdb.replication/invalid-table-retirement", "A table retirement names at least one table")));
                    return Ok(());
                }
                let message = proto::TablesRetired { table_names: tables.iter().map(TableRef::schema_and_table).collect(), as_of_micros: Some(as_of.0) };
                leader.enqueue(WriteBody::Message(ReplicaBody::TablesRetired(message)), self.partition.value().live().block_index(), Some(completion), &self.resolve.memory)
            }
            Command::External { mut writer, system_time, token, completion, .. } => {
                if !self.config.external_source {
                    let _ = completion.send(Err(Anomaly::incorrect("xtdb/not-external-source", "External writes require an external-source database")));
                    return Ok(());
                }
                let durable = self.partition.snapshot();
                let mut resolver = leader.resolver.take().ok_or_else(|| invalid("External resolution has no idle resolver"))?;
                let context = Arc::clone(&self.resolve);
                let clock = Arc::clone(&self.clock);
                leader.resolution = Some(Resolution { completion: Completion(Some(completion)), direct_admission: None, interactive: None, future: Box::pin(async move {
                    let result = resolver.resolve_external(durable, clock(), system_time, token, writer.as_mut(), &context).await;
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
