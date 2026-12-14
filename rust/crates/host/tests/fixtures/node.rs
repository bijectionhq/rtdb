use std::sync::Arc;

use rtdb_observe::CatalogMetrics;
use rtdb_auth::AuthUsers;
use rtdb_session::node_runtime::{Node, NodeDriver, NodeOptions, NodeServices, RuntimeAssembly};
use rtdb_tx::transaction_api::TransactionAuthorization;
use {rtdb_budget::memory::MemoryBudget, rtdb_value::error::Result};

/// Builds the services used by in-process protocol tests on a placed test cell.
pub fn local_services(
    transaction_authorization: Arc<dyn TransactionAuthorization>,
    catalog_users: Arc<dyn AuthUsers>,
    catalog_metrics: Arc<dyn CatalogMetrics>,
) -> NodeServices {
    NodeServices {
        cpu: None,
        entropy: Some(rtdb_effects::system::entropy()),
        monotonic: rtdb_effects::system::monotonic(),
        clock: rtdb_effects::system::wall(),
        transaction_authorization,
        catalog_users,
        catalog_metrics,
        execution_observer: None,
        tracer: None,
        scan_fragmenter: None,
        side_indexes: Arc::new(rtdb_query::SideIndexes::new([
            rtdb_search::search_plugin(),
            rtdb_host::node_assembly::default_side_indexes().unwrap()
                .get(&rtdb_format::vector_index_spec::VECTOR_KIND).unwrap().clone(),
            rtdb_ordered_index::ordered_index_plugin(),
        ]).expect("built-in side-index plug-ins have distinct KindIds")
            .with_functions(rtdb_host::node_assembly::default_function_catalog().unwrap())),
    }
}

pub async fn open(options: NodeOptions, services: NodeServices) -> Result<(Node, NodeDriver)> {
    let memory = MemoryBudget::new(options.execution_memory_bytes);
    let assembly = RuntimeAssembly {
        write_resolver: |input| Arc::new(rtdb_resolve::SqlResolve::new(rtdb_resolve::ResolveContext {
            database: input.database,
            storage: Arc::clone(input.files.engine_files()),
            memory: input.memory,
            query_options: input.query_options,
            side_indexes: input.side_indexes,
            cancellation: input.cancellation,
            default_tz: input.default_timezone,
            authorization: input.authorization,
            execution_observer: input.execution_observer,
            tracer: input.tracer,
        })),
    };
    Node::open_with_memory(options, services, memory, assembly).await
}
