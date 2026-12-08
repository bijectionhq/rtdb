use std::sync::{Arc, atomic::{AtomicU64, Ordering}};

use rtdb_cell::database_handle::read_capture::DatabaseRead;
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::database_handle::read_files::DatabaseFiles;
use rtdb_tx::{scheduled_operation::{ScheduledOperation, ScheduledWrite}, resolution::{ResolutionBatch, ResolvedWrite, Resolver}, values::TxOp};
use rtdb_tx::transaction_api::submission::SubmitOptions;
use rtdb_value::timestamp::Timestamp;
use rtdb_tx::transaction_api::TransactionAuthorization;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use tokio_util::sync::CancellationToken;

use rtdb_cell::{LocalAttachment, PlacementAt, PlacementToken};

use super::NodeOptions;
use crate::serving::{
    Attachment, ServingAttachment,
};
use rtdb_effects::WallClock;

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
    resolve: Arc<dyn Resolver>,
    pub(crate) memory: Arc<MemoryBudget>,
    serving: Arc<Attachment>,
    placement_token: Arc<PlacementToken>,
    submitted_bytes: AtomicU64,
    query_cpu: Arc<rtdb_query::QueryCpu>,
    fragment_origin: rtdb_query_scan::FragmentOrigin,
    side_indexes: Arc<rtdb_query::SideIndexes>,
    cancellation: CancellationToken,
}

impl Database {
    /// Validates side-index declaration options through the registered plug-in [`IndexSpec`] codec.
    pub fn validate_index_spec(
        &self,
        kind: &rtdb_format::derived::KindId,
        table: &rtdb_value::id::TableRef,
        name: &str,
        columns: &[String],
        partition_columns: &[String],
        options: &std::collections::BTreeMap<String, rtdb_value::value::Value>,
    ) -> Result<Vec<u8>> {
        let codec = self.side_indexes.spec(kind).ok_or_else(|| {
            Anomaly::unsupported(
                "rtdb.side-index/unknown-kind",
                format!("No side-index spec codec is registered for kind '{kind}'"),
            )
        })?;
        codec.validate(table, name, columns, partition_columns, options)
    }
    pub fn application_placement(&self) -> PlacementAt { self.placement_token.at() }
    pub(crate) fn placement_token(&self) -> &Arc<PlacementToken> { &self.placement_token }
    pub fn serving(&self) -> &Attachment { self.serving.as_ref() }

    pub fn wire_database_id(&self) -> uuid::Uuid { uuid::Uuid::from_bytes(self.serving.database_id()) }

    pub fn read_tokens(&self) -> rtdb_cell::database_handle::read_tokens::ReadTokens { self.serving.read_tokens() }

    pub fn name(&self) -> &str { &self.name }

    /// The 16-byte id of the database this attachment serves.
    pub fn database_id(&self) -> [u8; 16] { self.serving.database_id() }

    /// Distinguishes this attachment from every other attachment this process has opened, including later ones under the same name.
    pub fn attachment(&self) -> u64 { self.attachment }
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
        self.cancellation.cancel();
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

impl crate::AdapterAttachment for Database {
    fn database_id(&self) -> [u8; 16] { self.database_id() }

    fn adapter(&self) -> &dyn crate::Adapter {
        self.serving()
    }

    fn feed_key(&self) -> Option<&[u8]> {
        crate::AdapterAttachment::feed_key(self.serving())
    }
}

impl crate::AdapterLifecycleAttachment for Database {
    fn lifecycle(&self) -> &dyn rtdb_cell::AdapterLifecycle {
        self.serving()
    }
}

#[async_trait::async_trait]
impl crate::connection::PlacedWriteHost for Database {
    type Batch = Box<dyn ResolutionBatch>;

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
    fn open_across(&self, shards: rtdb_tx::resolution::ShardBase, now: Timestamp, options: SubmitOptions) -> Result<Self::Batch> {
        Arc::clone(&self.resolve).open_across(shards, now, options)
    }

    async fn apply_batch(batch: &mut Self::Batch, operation: ScheduledOperation<rtdb_sql::PreparedDml>) -> Result<()> {
        batch.apply(operation.into_operation()).await
    }

    fn batch_read(&self, batch: &Self::Batch) -> Result<crate::connection::PlacedBatchRead> {
        let read = match batch.shard_reads()? {
            Some(shards) => DatabaseRead::across(shards)?,
            None => DatabaseRead::from(batch.read()?),
        };
        Ok(crate::connection::PlacedBatchRead {
            capture: rtdb_query::OverlaidCapture::new(self.name.clone(), read.into_capture(&self.storage)?),
            inflight: rtdb_cell::database_handle::read_progress::InflightBasis::of(batch.base()),
            current_time: batch.system_time()?,
            claim_reads: Arc::clone(batch.claim_reads()),
        })
    }

    async fn finish_batch(&self, batch: Self::Batch) -> Result<ResolvedWrite> {
        batch.finish().await
    }
}

pub struct WriteResolverContext {
    pub database: String,
    pub files: DatabaseFiles,
    pub memory: Arc<MemoryBudget>,
    pub query_options: rtdb_query::QueryOptions,
    pub side_indexes: Arc<rtdb_query::SideIndexes>,
    pub cancellation: CancellationToken,
    pub default_timezone: String,
    pub authorization: Arc<dyn TransactionAuthorization>,
    pub execution_observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
    pub tracer: Option<Arc<dyn rtdb_observe::Tracer>>,
}

pub(crate) struct DatabaseFactory {
    pub write_resolver: fn(WriteResolverContext) -> Arc<dyn Resolver>,
    pub options: NodeOptions,
    pub memory: Arc<MemoryBudget>,
    /// The execution budget's child that every query on this node reserves from.
    pub query_memory: Arc<MemoryBudget>,
    pub clock: Arc<dyn WallClock>,
    pub cpu: Option<Arc<dyn rtdb_effects::CpuMeter>>,
    pub entropy: Option<Arc<dyn rtdb_effects::Entropy>>,
    pub monotonic: Arc<dyn rtdb_effects::Monotonic>,
    pub authorization: Arc<dyn TransactionAuthorization>,
    pub execution_observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
    pub tracer: Option<Arc<dyn rtdb_observe::Tracer>>,
    pub side_indexes: Arc<rtdb_query::SideIndexes>,
}

impl DatabaseFactory {
    /// The attachment of `name` that `placed` serves: it reads and resolves through the driver's own files.
    pub(crate) fn open(&self, name: String, placed: PlacedServingAttachment, parent: &CancellationToken) -> Result<Arc<Database>> {
        let PlacedServingAttachment { driver, token } = placed;
        let storage = driver.files().clone();
        let memory = Arc::clone(&self.memory);
        let query_cpu = Arc::new(rtdb_query::QueryCpu::new(self.cpu.clone()));
        let cancellation = parent.child_token();
        let resolve = (self.write_resolver)(WriteResolverContext {
            database: name.clone(), files: storage.clone(), memory: Arc::clone(&memory),
            query_options: self.options.query.clone(),
            side_indexes: Arc::clone(&self.side_indexes),
            cancellation: cancellation.clone(), default_timezone: self.options.default_timezone.clone(), authorization: Arc::clone(&self.authorization),
            execution_observer: self.execution_observer.clone(), tracer: self.tracer.clone() });
        let fragment_origin = rtdb_query_scan::FragmentOrigin { database: driver.database_id() };
        static ATTACHMENTS: AtomicU64 = AtomicU64::new(0);
        Ok(Arc::new(Database {
            attachment: ATTACHMENTS.fetch_add(1, Ordering::Relaxed), protected_equality_epoch: uuid::Uuid::new_v4(), name, storage, resolve, memory,
            serving: driver, placement_token: token,
            submitted_bytes: AtomicU64::new(0), query_cpu, fragment_origin,
            side_indexes: Arc::clone(&self.side_indexes), cancellation,
        }))
    }
}

fn closed() -> Anomaly { Anomaly::new(AnomalyCategory::Interrupted, "rtdb.session/database-closed", "Database is closed") }
