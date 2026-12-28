use std::sync::{Arc, atomic::{AtomicU64, Ordering}};

use rtdb_adapter_feeds::read_capture::DatabaseRead;
use rtdb_budget::memory::MemoryBudget;
use rtdb_adapter_feeds::read_files::DatabaseFiles;
use rtdb_database::resolution::{ResolutionBatch, ResolvedWrite, Resolver};
use rtdb_tx_contract::transaction_api::submission::SubmitOptions;
use rtdb_value::timestamp::Timestamp;
use rtdb_value::error::{Anomaly, Result};
use tokio_util::sync::CancellationToken;

use rtdb_database::attached::LocalAttachment;
use rtdb_history::attachment::placement::AttachmentGeneration;

use super::NodeOptions;
use crate::serving::Attachment;
use rtdb_database::serving::{HostedDatabase, ServingAttachment};
use bijection_effects::WallClock;

#[path = "database_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod database_step;
use database_step::{self as step, Refusal};

pub(crate) struct HostedServingAttachment {
    pub driver: Arc<Attachment>,
    pub token: Arc<AttachmentGeneration>,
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
    attachment_generation: Arc<AttachmentGeneration>,
    submitted_bytes: AtomicU64,
    query_cpu: Arc<rtdb_query::QueryCpu>,
    fragment_origin: rtdb_query_scan::FragmentOrigin,
    side_indexes: Arc<rtdb_query::SideIndexes>,
    interactive_conflicts: Arc<crate::connection::InteractiveConflicts>,
    cancellation: CancellationToken,
}

impl Database {
    /// Its node's count of transactions refused after their client read inside them.
    pub(crate) fn interactive_conflicts(&self) -> &crate::connection::InteractiveConflicts { &self.interactive_conflicts }

    /// Validates side-index declaration options through the registered plug-in [`IndexSpec`] codec.
    pub fn validate_index_spec(
        &self,
        kind: &rtdb_schema_vocab::index_declaration::KindId,
        table: &rtdb_storage_encoding::id::TableRef,
        name: &str,
        columns: &[String],
        partition_columns: &[String],
        options: &std::collections::BTreeMap<String, rtdb_storage_encoding::value::Value>,
    ) -> Result<Vec<u8>> {
        let codec = step::codec(self.side_indexes.spec(kind)).map_err(|()| {
            Anomaly::from_code(crate::errors::UNKNOWN_KIND, format!("No side-index spec codec is registered for kind '{kind}'"))
        })?;
        codec.validate(table, name, columns, partition_columns, options)
    }
    pub(crate) fn attachment_generation(&self) -> &Arc<AttachmentGeneration> { &self.attachment_generation }
    pub fn serving(&self) -> &Attachment { self.serving.as_ref() }

    pub fn wire_database_id(&self) -> uuid::Uuid { uuid::Uuid::from_bytes(self.database_id()) }

    pub fn read_tokens(&self) -> rtdb_adapter_feeds::read_tokens::ReadTokens { self.serving.placed().read_tokens() }

    pub fn name(&self) -> &str { &self.name }

    /// The 16-byte id of the database this attachment serves.
    pub fn database_id(&self) -> [u8; 16] { self.serving.placed().database_id() }

    /// Distinguishes this attachment from every other attachment this process has opened, including later ones under the same name.
    pub fn attachment(&self) -> u64 { self.attachment }
    pub fn fragment_origin(&self) -> &rtdb_query_scan::FragmentOrigin { &self.fragment_origin }
    pub fn cache_bytes(&self) -> u64 { step::retained_bytes(self.storage.pool_retained_bytes()) }
    pub(crate) fn query_cpu_tracker(&self) -> Option<Arc<rtdb_query::QueryCpu>> {
        step::tracker(Arc::clone(&self.query_cpu), self.query_cpu.is_observed())
    }
    pub fn submitted_bytes(&self) -> u64 { self.submitted_bytes.load(Ordering::Relaxed) }
    pub fn storage(&self) -> &DatabaseFiles { &self.storage }
    pub(crate) fn cancel(&self) {
        self.cancellation.cancel();
    }

    pub(crate) fn require_writable(&self) -> Result<()> {
        let analytical = (!self.cancellation.is_cancelled()).then(|| self.serving.placed().is_stateless_analytical());
        step::write_access(analytical).map_err(|reason| match reason {
            Refusal::Closed => closed(),
            Refusal::ReadOnly => Anomaly::from_code(
                crate::errors::READ_ONLY_TX,
                "Stateless analytical reader holds no writer tenure and refuses write statements",
            ),
        })
    }
}

impl LocalAttachment for Database {
    fn name(&self) -> &str { Database::name(self) }

    fn attachment_generation(&self) -> &Arc<AttachmentGeneration> { Database::attachment_generation(self) }

    fn cancel(&self) { Database::cancel(self); }
}

impl ServingAttachment for Database {
    fn placed(&self) -> &HostedDatabase { self.serving.placed().as_ref() }
}

/// SQL resolution of a session's write on this database (`crate::connection::placed_write`).
impl Database {
    /// A batch resolving against the admitted read.
    pub(crate) fn open_batch(&self, read: DatabaseRead, now: Timestamp, options: SubmitOptions, visibility: rtdb_domain::scope::DecisionScope) -> Result<Box<dyn ResolutionBatch>> {
        Arc::clone(&self.resolve).open(read.into_engine_read(), now, options, visibility)
    }


    pub(crate) async fn finish_batch(&self, batch: Box<dyn ResolutionBatch>) -> Result<ResolvedWrite> {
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
    pub entropy: Arc<dyn bijection_effects::Entropy>,
    pub monotonic: Arc<dyn bijection_effects::Monotonic>,
    pub execution_observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
    pub tracer: Option<Arc<dyn rtdb_observe::Tracer>>,
    pub side_indexes: Arc<rtdb_query::SideIndexes>,
    pub external_tables: Arc<rtdb_query::ExternalTables>,
    /// This node's count of transactions refused after their client read inside them, shared by its attachments.
    pub interactive_conflicts: Arc<crate::connection::InteractiveConflicts>,
}

impl DatabaseFactory {
    /// The attachment of `name` that `placed` serves: it reads and resolves through the driver's own files.
    pub(crate) fn open(&self, name: String, placed: HostedServingAttachment, parent: &CancellationToken) -> Result<Arc<Database>> {
        let HostedServingAttachment { driver, token } = placed;
        let storage = driver.placed().files().clone();
        let memory = Arc::clone(&self.memory);
        let query_cpu = Arc::new(rtdb_query::QueryCpu::new(self.cpu.clone()));
        let cancellation = parent.child_token();
        let resolve = (self.write_resolver)(WriteResolverContext {
            database: name.clone(), files: storage.clone(), memory: Arc::clone(&memory),
            query_options: self.options.query.clone(),
            side_indexes: Arc::clone(&self.side_indexes),
            cancellation: cancellation.clone(), default_timezone: self.options.default_timezone.clone(),
            execution_observer: self.execution_observer.clone(), tracer: self.tracer.clone() });
        let placed = driver.placed().database_id();
        static ATTACHMENTS: AtomicU64 = AtomicU64::new(0);
        let ticket = ATTACHMENTS.fetch_add(1, Ordering::Relaxed);
        let opening = step::opening(ticket, placed, rtdb_effects::entropy::uuid_from(self.entropy.as_ref()).map_err(|_| rtdb_value::errors::entropy_failed())?);
        let fragment_origin = rtdb_query_scan::FragmentOrigin { database: opening.fragment };
        Ok(Arc::new(Database {
            attachment: opening.attachment, protected_equality_epoch: uuid::Uuid::from_bytes(opening.equality),
            name, storage, resolve, memory,
            serving: driver, attachment_generation: token,
            submitted_bytes: AtomicU64::new(opening.submitted), query_cpu, fragment_origin,
            side_indexes: Arc::clone(&self.side_indexes), interactive_conflicts: Arc::clone(&self.interactive_conflicts),
            cancellation,
        }))
    }
}

fn closed() -> Anomaly { Anomaly::from_code(crate::errors::DATABASE_CLOSED, "Database is closed") }
