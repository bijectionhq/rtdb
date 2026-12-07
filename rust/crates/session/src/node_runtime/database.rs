use std::sync::{Arc, atomic::{AtomicU64, Ordering}};

use rtdb_cell::database_handle::read_capture::DatabaseRead;
use rtdb_budget::memory::MemoryBudget;
use crate::connection::placed_receipts::AwaitAuthority;
use rtdb_cell::database_handle::read_files::DatabaseFiles;
use rtdb_tx::{decision_clock::DecisionObserver, scheduled_operation::{ScheduledOperation, ScheduledWrite}, session_write::{WriteBatch, WriteResolver}, values::TxOp};
use rtdb_tx::transaction_api::{FootprintGrantOptions, submission::SubmitOptions};
use rtdb_value::timestamp::Timestamp;
use rtdb_tx::transaction_api::TransactionAuthorization;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use tokio_util::sync::CancellationToken;

use rtdb_cell::{LocalAttachment, PlacementAt, PlacementToken};

use super::NodeOptions;
use crate::serving::{
    Attachment, ServingAttachment,
};
use crate::custody::release::{CustodyAttachment, CustodyProviderSlot};
use rtdb_auth::Clock;

pub(crate) struct PlacedServingAttachment {
    pub driver: Arc<Attachment>,
    pub token: Arc<PlacementToken>,
}

/// A database a placement authority put on this node: the Multi driver that serves it, and the placement that put it here.
pub struct Database {
    attachment: u64,
    pub(crate) protected_equality_epoch: uuid::Uuid,
    name: String,
    pub(crate) storage: DatabaseFiles,
    resolve: Arc<dyn WriteResolver>,
    pub(crate) memory: Arc<MemoryBudget>,
    serving: Arc<Attachment>,
    placement_token: Arc<PlacementToken>,
    custody_provider: CustodyProviderSlot,
    pub(crate) await_authority: AwaitAuthority,
    submitted_bytes: AtomicU64,
    query_cpu: Arc<rtdb_query::QueryCpu>,
    fragment_origin: rtdb_query_scan::FragmentOrigin,
    cancellation: CancellationToken,
}

impl Database {
    pub fn application_placement(&self) -> PlacementAt { self.placement_token.at() }
    pub(crate) fn placement_token(&self) -> &Arc<PlacementToken> { &self.placement_token }
    pub fn serving(&self) -> &Attachment { self.serving.as_ref() }

    pub fn wire_database_id(&self) -> uuid::Uuid { uuid::Uuid::from_bytes(self.serving.database_id()) }

    pub fn read_tokens(&self) -> rtdb_cell::database_handle::read_tokens::ReadTokens { self.serving.read_tokens() }

    pub fn query_files(&self) -> crate::QueryFiles {
        self.storage().clone().into()
    }

    pub fn name(&self) -> &str { &self.name }

    /// The 16-byte id of the database this attachment serves.
    pub fn database_id(&self) -> [u8; 16] { self.serving.database_id() }

    /// Distinguishes this attachment from every other attachment this process has opened, including later ones under the same name.
    pub fn attachment(&self) -> u64 { self.attachment }
    /// The immutable receipt authority of this live writer attachment.
    pub fn placed_writer_scope(&self) -> Option<rtdb_format::PlacedAttemptScope> {
        match &self.await_authority {
            AwaitAuthority::Live { codec, .. } => Some(codec.scope()),
            _ => None,
        }
    }
    pub fn fragment_origin(&self) -> &rtdb_query_scan::FragmentOrigin { &self.fragment_origin }
    pub fn cache_bytes(&self) -> u64 { self.storage.pool_retained_bytes() as u64 }
    pub fn observe_query_cpu(&self) -> Option<u64> { self.query_cpu.observe() }
    pub(crate) fn query_cpu_tracker(&self) -> Option<Arc<rtdb_query::QueryCpu>> {
        Some(Arc::clone(&self.query_cpu)).filter(|counter| counter.is_observed())
    }
    pub fn submitted_bytes(&self) -> u64 { self.submitted_bytes.load(Ordering::Relaxed) }
    pub(crate) fn record_submission(&self, bytes: u64) { self.submitted_bytes.fetch_add(bytes, Ordering::Relaxed); }
    pub fn storage(&self) -> &DatabaseFiles { &self.storage }
    pub(crate) fn cancel(&self) {
        self.custody_provider.close(&self.cancellation);
    }

    fn require_writable(&self) -> Result<()> {
        if self.cancellation.is_cancelled() { return Err(closed()); }
        Ok(())
    }
}

impl LocalAttachment for Database {
    fn name(&self) -> &str { Database::name(self) }

    fn placement_token(&self) -> &Arc<PlacementToken> { Database::placement_token(self) }

    fn cancel(&self) { Database::cancel(self); }
}

impl ServingAttachment for Database {
    fn serving(&self) -> &Attachment { Database::serving(self) }
}

impl CustodyAttachment for Database {
    fn custody_provider(&self) -> &CustodyProviderSlot { &self.custody_provider }
    fn custody_cancellation(&self) -> &CancellationToken { &self.cancellation }
    fn custody_read_keys(&self) -> Result<rtdb_cell::database_handle::custody_reads::CustodyReadKeys> {
        Ok(self.read_tokens().custody_keys())
    }
}

impl crate::AdapterAttachment for Database {
    fn database_id(&self) -> [u8; 16] { self.database_id() }

    fn adapter(&self) -> &dyn crate::Adapter {
        self.serving()
    }
}

impl crate::AdapterLifecycleAttachment for Database {
    fn lifecycle(&self) -> &dyn rtdb_cell::AdapterLifecycle {
        self.serving()
    }
}

#[async_trait::async_trait]
impl crate::connection::PlacedWriteHost for Database {
    type Batch = Box<dyn WriteBatch>;

    fn require_writable(&self) -> Result<()> { Database::require_writable(self) }

    fn database_name(&self) -> &str { &self.name }

    fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }

    fn fingerprint(&self, operations: &[TxOp], options: &SubmitOptions) -> Result<[u8; 32]> {
        self.resolve.fingerprint(operations, options)
    }

    fn open_batch(&self, read: DatabaseRead, now: Timestamp, options: SubmitOptions) -> Result<Self::Batch> {
        Arc::clone(&self.resolve).open(read.into_engine_read(), now, options)
    }

    /// The batch reads every part of `shards` as one read (SHARD-v1 §4, §6.2).
    fn open_across(&self, shards: rtdb_tx::session_write::ShardBase, now: Timestamp, options: SubmitOptions) -> Result<Self::Batch> {
        Arc::clone(&self.resolve).open_across(shards, now, options)
    }

    async fn apply_batch(batch: &mut Self::Batch, operation: ScheduledOperation<rtdb_sql::PreparedDml>) -> Result<()> {
        batch.apply(operation.into_operation()).await
    }

    fn batch_read(batch: &Self::Batch) -> Result<crate::connection::PlacedBatchRead> {
        let read = match batch.shard_reads()? {
            Some(shards) => DatabaseRead::across(shards)?,
            None => batch.read()?.into(),
        };
        Ok(crate::connection::PlacedBatchRead {
            read,
            inflight: rtdb_cell::database_handle::read_progress::InflightBasis::of(batch.base()),
            current_time: batch.system_time()?,
            claim_reads: Arc::clone(batch.claim_reads()),
        })
    }

    async fn materialize_batch(&self, batch: Self::Batch) -> Result<(rtdb_cell::database_handle::transaction::ResolvedEffects, rtdb_keys::claims::ClaimEvidence)> {
        batch.materialize().await.map(|(ops, evidence)| (ops.into(), evidence))
    }
}

pub struct WriteResolverContext {
    pub footprint_grants: FootprintGrantOptions,
    pub decision_clock: Option<Arc<dyn DecisionObserver>>,
    pub write_event_origins: bool,
    pub database: String,
    pub files: DatabaseFiles,
    pub memory: Arc<MemoryBudget>,
    pub query_options: rtdb_query::QueryOptions,
    pub indexes: Arc<[Arc<dyn rtdb_query::IndexAccess>]>,
    pub cancellation: CancellationToken,
    pub default_timezone: String,
    pub authorization: Arc<dyn TransactionAuthorization>,
    pub execution_observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
    pub tracer: Option<Arc<dyn rtdb_observe::Tracer>>,
}

pub(crate) struct DatabaseFactory {
    pub write_resolver: fn(WriteResolverContext) -> Arc<dyn WriteResolver>,
    pub options: NodeOptions,
    pub memory: Arc<MemoryBudget>,
    /// The execution budget's child that every query on this node reserves from.
    pub query_memory: Arc<MemoryBudget>,
    pub clock: Arc<dyn Clock>,
    pub decision_clock: Option<Arc<dyn DecisionObserver>>,
    pub authorization: Arc<dyn TransactionAuthorization>,
    pub execution_observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
    pub tracer: Option<Arc<dyn rtdb_observe::Tracer>>,
    pub indexes: Arc<[Arc<dyn rtdb_query::IndexAccess>]>,
    /// Whether the node's artefacts read entity history, so that resolved writes record their events' origins.
    pub write_event_origins: bool,
}

impl DatabaseFactory {
    /// The attachment of `name` that `placed` serves: it reads and resolves through the driver's own files.
    pub(crate) fn open(&self, name: String, placed: PlacedServingAttachment, parent: &CancellationToken) -> Result<Arc<Database>> {
        let PlacedServingAttachment { driver, token } = placed;
        let storage = driver.files().clone();
        let memory = Arc::clone(&self.memory);
        let query_cpu = Arc::new(rtdb_query::QueryCpu::default());
        let cancellation = parent.child_token();
        let resolve = (self.write_resolver)(WriteResolverContext {
            footprint_grants: self.options.footprint_grants,
            decision_clock: self.decision_clock.clone(),
            write_event_origins: self.write_event_origins,
            database: name.clone(), files: storage.clone(), memory: Arc::clone(&memory),
            query_options: self.options.query.clone(),
            indexes: Arc::clone(&self.indexes),
            cancellation: cancellation.clone(), default_timezone: self.options.default_timezone.clone(), authorization: Arc::clone(&self.authorization),
            execution_observer: self.execution_observer.clone(), tracer: self.tracer.clone() });
        let fragment_origin = rtdb_query_scan::FragmentOrigin { database: driver.database_id() };
        static ATTACHMENTS: AtomicU64 = AtomicU64::new(0);
        Ok(Arc::new(Database {
            attachment: ATTACHMENTS.fetch_add(1, Ordering::Relaxed), protected_equality_epoch: uuid::Uuid::new_v4(), name, storage, resolve, memory,
            serving: driver, placement_token: token,
            custody_provider: Default::default(), await_authority: AwaitAuthority::SourcePosition,
            submitted_bytes: AtomicU64::new(0), query_cpu, fragment_origin, cancellation,
        }))
    }
}

fn closed() -> Anomaly { Anomaly::new(AnomalyCategory::Interrupted, "xtdb/database-closed", "Database is closed") }
