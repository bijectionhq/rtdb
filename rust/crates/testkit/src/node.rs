use std::sync::Arc;

use rtdb_unit_store::artefact_io::LocalArtefactStager;
use rtdb_observe::CatalogMetrics;
use rtdb_auth::AuthUsers;
use rtdb_query::IndexAccess;
use rtdb_session::node_runtime::{Node, NodeDriver, NodeOptions, NodeServices, RuntimeAssembly};
use rtdb_tx::transaction_api::TransactionAuthorization;
use {rtdb_budget::memory::MemoryBudget, rtdb_value::error::Result};

/// Builds the services used by in-process protocol tests on a placed test cell.
pub fn local_services(
    transaction_authorization: Arc<dyn TransactionAuthorization>,
    catalog_users: Arc<dyn AuthUsers>,
    catalog_metrics: Arc<dyn CatalogMetrics>,
) -> NodeServices {
    let search = rtdb_search::SearchRuntime::new(256 << 20, &LocalArtefactStager);
    let indexes: Vec<Arc<dyn IndexAccess>> = vec![
        search.accelerator(),
        Arc::new(rtdb_vector::VectorAccelerator::default()),
    ];
    NodeServices {
        cpu: None,
        entropy: Some(crate::entropy()),
        monotonic: crate::monotonic(),
        clock: crate::wall(),
        transaction_authorization,
        catalog_users,
        catalog_metrics,
        execution_observer: None,
        tracer: None,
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
    let assembly = RuntimeAssembly {
        write_resolver: |input| Arc::new(rtdb_resolve::SqlResolve::new(rtdb_resolve::ResolveContext {
            footprint_grants: input.footprint_grants,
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
        ordered_index: || Arc::new(rtdb_ordered_index::OrderedIndexAccelerator::new()),
    };
    Node::open_with_memory(options, services, memory, assembly).await
}

pub fn trace_recording(
    memory: Arc<MemoryBudget>,
    capacity: usize,
    query: bool,
    transaction: bool,
) -> Result<(Arc<rtdb_metrics::TraceRecorder>, rtdb_metrics::TraceReceiver)> {
    rtdb_metrics::TraceRecorder::new(memory, capacity, query, transaction, crate::monotonic(), crate::wall(), crate::entropy())
}
