use std::sync::{Arc, atomic::{AtomicU64, Ordering}};

use rtdb_columnar::MemoryBudget;
use rtdb_keys::storage::ObjectStore;
use rtdb_session::placed_receipts::AwaitAuthority;
use rtdb_keys::storage::cache::BufferPool;
use rtdb_resolve::{ResolveContext, SqlResolve};
use rtdb_tx::TransactionAuthorization;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio_util::sync::CancellationToken;

use rtdb_cell::{LocalAttachment, PlacementToken};

use crate::NodeOptions;
use rtdb_session::serving::ServingDriver;
use rtdb_session::auth::Clock;

/// Cell routing coordinates. The directory epoch identifies the placement
/// session while the application series acquires its own log writer epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ApplicationPlacement {
    pub installation: uuid::Uuid,
    pub directory_epoch: u64,
    /// The segment the head CAS at `directory_epoch` installed.
    pub segment: u128,
}

pub(crate) struct PlacedServingAttachment {
    pub driver: Arc<dyn ServingDriver>,
    pub placement: ApplicationPlacement,
    pub token: Arc<PlacementToken>,
    pub budget: Option<(Arc<MemoryBudget>, Arc<rtdb_query::QueryCpu>)>,
}

/// A database a placement authority put on this node: the Multi driver that serves it, and the placement that put it here.
pub struct Database {
    attachment: u64,
    pub(crate) protected_equality_epoch: uuid::Uuid,
    name: String,
    pub(crate) storage: Arc<BufferPool>,
    pub(crate) resolve: Arc<SqlResolve>,
    pub(crate) memory: Arc<MemoryBudget>,
    serving: Arc<dyn ServingDriver>,
    application_placement: ApplicationPlacement,
    placement_token: Arc<PlacementToken>,
    pub(crate) custody_provider: crate::serving::custody_release::CustodyProviderSlot,
    pub(crate) await_authority: AwaitAuthority,
    submitted_bytes: AtomicU64,
    query_cpu: Arc<rtdb_query::QueryCpu>,
    fragment_origin: rtdb_query_scan::FragmentOrigin,
    cancellation: CancellationToken,
}

impl Database {
    pub fn application_placement(&self) -> ApplicationPlacement { self.application_placement }
    pub(crate) fn placement_token(&self) -> &Arc<PlacementToken> { &self.placement_token }
    pub fn serving_driver(&self) -> &dyn ServingDriver { self.serving.as_ref() }

    pub(crate) fn original_custody_carrier_log<'a>(
        &'a self,
        authority: crate::serving::custody_release::CustodyCarrierAuthority,
        writer: rtdb_erasure::custody_retirement::OriginalWriterPoint,
        original: &'a dyn rtdb_erasure::custody_retirement::OriginalCarrierObservations,
    ) -> Result<crate::serving::custody_release::AttachedCustodyCarrierLog<'a>> {
        use crate::serving::custody_release::AttachedCustodyCarrierLog;
        use rtdb_erasure::custody_retirement::release_unavailable;
        if self.cancellation.is_cancelled() || !self.serving.features().contains(&"transact") {
            return Err(release_unavailable());
        }
        AttachedCustodyCarrierLog::new(self.serving.as_ref(), authority, writer, original)
    }

    pub fn wire_database_id(&self) -> uuid::Uuid { uuid::Uuid::from_bytes(self.serving.database_id()) }

    pub fn token_authority(&self) -> Result<rtdb_keys::storage::crypt::tokens::TokenAuthority> {
        self.serving.token_authority().ok_or_else(|| Anomaly::unsupported(
            "rtdb/token-authority", "This serving driver has no shared token authority",
        ))
    }

    pub fn wire_tokens_supported(&self) -> bool { self.serving.token_authority().is_some() }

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
    pub fn object_store(&self) -> &Arc<dyn ObjectStore> { self.storage.object_store() }
    pub fn storage(&self) -> &Arc<BufferPool> { &self.storage }
    pub(crate) fn cancel(&self) {
        self.custody_provider.close(&self.cancellation);
    }

    pub(crate) fn custody_provider_lifetime(&self) -> CancellationToken { self.cancellation.child_token() }
    pub(crate) fn require_writable(&self) -> Result<()> {
        if self.cancellation.is_cancelled() { return Err(closed()); }
        Ok(())
    }
}

impl LocalAttachment for Database {
    fn name(&self) -> &str { Database::name(self) }

    fn placement_token(&self) -> &Arc<PlacementToken> { Database::placement_token(self) }

    fn cancel(&self) { Database::cancel(self); }
}

impl rtdb_session::AdapterAttachment for Database {
    fn database_id(&self) -> [u8; 16] { self.database_id() }

    fn adapter(&self) -> Option<&dyn rtdb_session::Adapter> {
        self.serving_driver().adapter()
    }

    fn adapter_lifecycle(&self) -> Option<&dyn rtdb_session::AdapterLifecycle> {
        self.serving_driver().lifecycle().map(|driver| driver as &dyn rtdb_session::AdapterLifecycle)
    }
}

#[async_trait::async_trait]
impl rtdb_session::PlacedWriteHost for Database {
    type Batch = rtdb_resolve::WriterBatch;

    fn serving_driver(&self) -> &dyn ServingDriver { Database::serving_driver(self) }
    fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }

    fn fingerprint(&self, operations: &[rtdb_tx::TxOp], options: &rtdb_tx::SubmitOptions) -> Result<[u8; 32]> {
        rtdb_resolve::submission_fingerprint(operations, options, self.name(), &self.memory)
    }

    fn open_batch(&self, read: rtdb_fold::read::Read, now: rtdb_types::Timestamp, options: rtdb_tx::SubmitOptions) -> Result<Self::Batch> {
        rtdb_resolve::WriterBatch::open(read, now, options, Arc::clone(&self.resolve))
    }

    async fn apply_batch(batch: &mut Self::Batch, operation: rtdb_tx::ScheduledOperation<rtdb_sql::PreparedDml>) -> Result<()> {
        batch.apply(operation).await
    }

    fn batch_read(batch: &Self::Batch) -> Result<rtdb_session::PlacedBatchRead> {
        Ok(rtdb_session::PlacedBatchRead {
            read: batch.read()?,
            inflight: rtdb_fold::meta::erase_inflight::InflightBasis::of(batch.base()),
            current_time: batch.system_time()?,
            claim_reads: Arc::clone(batch.claim_reads()),
        })
    }

    async fn materialize_batch(&self, batch: Self::Batch) -> Result<(Vec<rtdb_tx::transact::Op>, rtdb_types::rtdb_v1::ClaimEvidence)> {
        batch.materialize(&self.storage, &self.memory).await
    }
}

pub(crate) struct DatabaseFactory {
    pub options: NodeOptions,
    pub memory: Arc<MemoryBudget>,
    /// The execution budget's child that every query on this node reserves from.
    pub query_memory: Arc<MemoryBudget>,
    pub clock: Arc<dyn Clock>,
    pub decision_clock: Option<Arc<dyn rtdb_tx::DecisionClock>>,
    pub authorization: Arc<dyn TransactionAuthorization>,
    pub execution_observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
    pub tracer: Option<Arc<dyn rtdb_observe::Tracer>>,
    pub accelerators: Arc<[Arc<dyn rtdb_query::ScanAccelerator>]>,
    /// Whether the node's artefacts read entity history, so that resolved writes record their events' origins.
    pub write_event_origins: bool,
}

impl DatabaseFactory {
    /// The attachment of `name` that `placed` serves: it reads and resolves through the driver's own files.
    pub(crate) fn open(&self, name: String, placed: PlacedServingAttachment, parent: &CancellationToken) -> Result<Arc<Database>> {
        let PlacedServingAttachment { driver, placement, token, budget } = placed;
        let storage = driver.files().ok_or_else(|| Anomaly::fault("rtdb/multi-attachment", "A placed driver serves no files"))?;
        let (memory, query_cpu) = budget.unwrap_or_else(|| (Arc::clone(&self.memory), Arc::new(rtdb_query::QueryCpu::default())));
        let cancellation = parent.child_token();
        let resolve = Arc::new(SqlResolve::new(ResolveContext {
            footprint_grants: self.options.footprint_grants,
            decision_clock: self.decision_clock.clone(),
            write_event_origins: self.write_event_origins,
            owned_witness_scope: None,
            database: name.clone(), storage: Arc::clone(&storage), memory: Arc::clone(&memory),
            query_options: self.options.query.clone(),
            scan_accelerators: Arc::clone(&self.accelerators),
            cancellation: cancellation.clone(), default_tz: self.options.default_timezone.clone(), authorization: Arc::clone(&self.authorization),
            execution_observer: self.execution_observer.clone(), tracer: self.tracer.clone() }));
        let fragment_origin = rtdb_query_scan::FragmentOrigin { database: driver.database_id() };
        static ATTACHMENTS: AtomicU64 = AtomicU64::new(0);
        Ok(Arc::new(Database {
            attachment: ATTACHMENTS.fetch_add(1, Ordering::Relaxed), protected_equality_epoch: uuid::Uuid::new_v4(), name, storage, resolve, memory,
            serving: driver, application_placement: placement, placement_token: token,
            custody_provider: Default::default(), await_authority: AwaitAuthority::SourcePosition,
            submitted_bytes: AtomicU64::new(0), query_cpu, fragment_origin, cancellation,
        }))
    }
}

fn closed() -> Anomaly { Anomaly::new(AnomalyCategory::Interrupted, "xtdb/database-closed", "Database is closed") }
