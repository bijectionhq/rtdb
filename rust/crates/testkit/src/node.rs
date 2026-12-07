use std::sync::Arc;

use rtdb_unit_store::artefact_io::LocalArtefactStager;
use rtdb_observe::CatalogMetrics;
use rtdb_ordered_index::{CacheSynchronization, DecodeScheduler, DecodeWork, ExclusiveState, ExclusiveValue, MemoLoad, MemoSlot, MemoValue, OrderedIndexRuntime};
use rtdb_plan::CatalogUsers;
use rtdb_query::IndexAccess;
use rtdb_session::node_runtime::{Node, NodeDriver, NodeOptions, NodeServices, RuntimeAssembly};
use rtdb_tx::transaction_api::TransactionAuthorization;
use {rtdb_budget::memory::MemoryBudget, rtdb_value::error::Result};

use crate::TestHostClock;

/// Builds the services used by in-process protocol tests on a placed test cell.
pub fn local_services(
    transaction_authorization: Arc<dyn TransactionAuthorization>,
    catalog_users: Arc<dyn CatalogUsers>,
    catalog_metrics: Arc<dyn CatalogMetrics>,
) -> NodeServices {
    let search = rtdb_search::SearchRuntime::new(256 << 20, &LocalArtefactStager);
    let indexes: Vec<Arc<dyn IndexAccess>> = vec![
        search.accelerator(),
        Arc::new(rtdb_vector::VectorAccelerator::default()),
    ];
    NodeServices {
        runtime_clock: &TestHostClock,
        cpu: None,
        entropy: Some(Arc::new(TestHostClock)),
        monotonic: Some(Arc::new(TestHostClock)),
        clock: Arc::new(&TestHostClock as &'static dyn rtdb_budget::runtime::HostClock),
        transaction_authorization,
        catalog_users,
        catalog_metrics,
        execution_observer: None,
        tracer: None,
        decision_clock: None,
        scan_fragmenter: None,
        indexes,
        side_indexes: Arc::new(rtdb_query::SideIndexes::new([
            rtdb_search::search_plugin(),
            rtdb_vector::vector_plugin(),
            rtdb_ordered_index::ordered_index_plugin(),
        ]).expect("built-in side-index plug-ins have distinct KindIds")),
    }
}

pub async fn open(options: NodeOptions, services: NodeServices) -> Result<(Node, NodeDriver)> {
    let memory = MemoryBudget::new(options.execution_memory_bytes);
    rtdb_metrics::storage_trace::install();
    let assembly = RuntimeAssembly {
        write_resolver: |input| Arc::new(rtdb_resolve::SqlResolve::new(rtdb_resolve::ResolveContext {
            footprint_grants: input.footprint_grants,
            decision_clock: input.decision_clock,
            owned_witness_scope: None,
            database: input.database,
            storage: Arc::clone(input.files.engine_files()),
            memory: input.memory,
            query_options: input.query_options,
            indexes: input.indexes,
            cancellation: input.cancellation,
            default_tz: input.default_timezone,
            authorization: input.authorization,
            execution_observer: input.execution_observer,
            tracer: input.tracer,
        })),
        initialize: |clock| {
            rtdb_metrics::arrow_flow::install(clock);
        },
        ordered_index: || Arc::new(rtdb_ordered_index::OrderedIndexAccelerator::new(ORDERED_RUNTIME)),
        ordered_inventory: || Arc::new(rtdb_ordered_index::Inventory::new(ORDERED_RUNTIME)),
    };
    Node::open_with_memory(options, services, memory, assembly).await
}

const ORDERED_RUNTIME: OrderedIndexRuntime = OrderedIndexRuntime {
    decoder: &InlineDecode,
    caches: &TestCaches,
};

struct InlineDecode;

impl DecodeScheduler for InlineDecode {
    fn decode(&self, work: DecodeWork) -> DecodeWork { work }
}

struct TestCaches;

impl CacheSynchronization for TestCaches {
    fn exclusive(&self, value: Box<ExclusiveValue>) -> Box<dyn ExclusiveState> {
        Box::new(LockedCache(parking_lot::Mutex::new(value)))
    }

    fn once(&self) -> Box<dyn MemoSlot> {
        Box::new(MemoCache(tokio::sync::OnceCell::new()))
    }
}

struct LockedCache(parking_lot::Mutex<Box<ExclusiveValue>>);

impl ExclusiveState for LockedCache {
    fn with(&self, action: &mut dyn FnMut(&mut ExclusiveValue)) { action(self.0.lock().as_mut()); }
}

struct MemoCache(tokio::sync::OnceCell<MemoValue>);

impl MemoSlot for MemoCache {
    fn get_or_try_init<'a>(&'a self, load: MemoLoad<'a>) -> MemoLoad<'a> {
        Box::pin(async move { self.0.get_or_try_init(|| load).await.cloned() })
    }
}

pub fn trace_recording(
    memory: Arc<MemoryBudget>,
    capacity: usize,
    query: bool,
    transaction: bool,
) -> Result<(Arc<rtdb_metrics::TraceRecorder>, rtdb_metrics::TraceReceiver)> {
    let clock = Arc::new(crate::TestHostClock);
    rtdb_metrics::TraceRecorder::new(memory, capacity, query, transaction, Arc::clone(&clock), Arc::clone(&clock), clock)
}

pub fn enable_diagnostic_recording() {
    rtdb_metrics::dst_trace::enable();
}
