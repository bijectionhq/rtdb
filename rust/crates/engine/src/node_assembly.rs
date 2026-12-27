use std::sync::Arc;

use rtdb_observe::CatalogMetrics;
use rtdb_session::node_runtime::{Node, NodeDriver, NodeOptions, NodeServices, RuntimeAssembly};
use {rtdb_budget::memory::MemoryBudget, rtdb_value::error::Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod node_assembly_step;

use node_assembly_step::BuiltIn;

struct VectorRouterRecords;

#[async_trait::async_trait]
impl rtdb_query_scan::side_index::RouterRecords for VectorRouterRecords {
    async fn committed(
        &self, capture: &rtdb_query_scan::side_index::PartitionCapture<'_>,
        admission: &mut rtdb_catalog::Admission,
    ) -> Result<Vec<rtdb_index::router::CommittedRouter>> {
        let read = capture.partition.read();
        // The routers of the owner's pinned head, read at the cut's version and its one time (SHARD-v2 ix-routers).
        let Some(cut) = capture.partition.cut().timed() else { return Ok(Vec::new()) };
        let cut = rtdb_value::coord::TimedCut { basis: read.cut().basis, ..cut };
        rtdb_fold_persisted::router_rows::committed_vector_routers(read.head(), capture.storage, cut, admission).await
    }
}

/// The immutable row-local function catalog assembled at the start of a process with built-ins and side-index scalars.
pub fn default_function_catalog() -> Result<Arc<rtdb_lang::FunctionCatalog>> {
    let catalog = (0..)
        .map_while(node_assembly_step::scalars_at)
        .fold(rtdb_lang::FunctionCatalogBuilder::with_builtins(), |catalog, kind| catalog.register_plugin_scalars(scalars(kind)))
        .build()?;
    Ok(Arc::new(catalog))
}

fn scalars(kind: BuiltIn) -> Vec<rtdb_lang::FunctionDef> {
    match kind {
        BuiltIn::Search => rtdb_sql_indexes::search::scalar_defs(),
        BuiltIn::Vector => rtdb_sql_indexes::vector::scalar_defs(),
        BuiltIn::Spatial => rtdb_sql_indexes::spatial::scalar_defs(),
        BuiltIn::Ordered => Vec::new(),
    }
}

fn plugin(kind: BuiltIn) -> rtdb_query_scan::side_index::SideIndexPlugin {
    match kind {
        BuiltIn::Search => rtdb_sql_indexes::search::search_plugin(),
        BuiltIn::Vector => rtdb_sql_indexes::vector::vector_plugin(Arc::new(VectorRouterRecords)),
        BuiltIn::Spatial => rtdb_sql_indexes::spatial::spatial_plugin(),
        BuiltIn::Ordered => rtdb_sql_indexes::ordered::ordered_index_plugin(),
    }
}

/// The immutable side-index plug-in registry assembled at the start of a process.
pub fn default_side_indexes() -> Result<Arc<rtdb_query::SideIndexes>> {
    let plugins = (0..).map_while(node_assembly_step::plugin_at).map(plugin);
    Ok(Arc::new(rtdb_query::SideIndexes::new(plugins)?.with_functions(default_function_catalog()?)))
}

/// Maintenance materializes the signed projections missing from files owned by the domain
/// (wave 46 I1, I5).
pub fn default_derived_kinds() -> rtdb_fold_persisted::derived_kinds::DerivedKinds {
    rtdb_fold_persisted::derived_kinds::DerivedKinds::default()
        .with_sections(Arc::new(rtdb_maintenance::typed_projections::TypedProjections))
}

/// The node services of one process, reading time, CPU and entropy through the process's injected `effects`.
#[allow(clippy::expect_used, reason = "The built-in plug-ins are constants of this program.")]
pub fn local_services(effects: &rtdb_effects::Effects, metrics: Arc<dyn CatalogMetrics>) -> NodeServices {
    NodeServices {
        clock: Arc::clone(effects.wall()),
        cpu: effects.cpu().cloned(),
        entropy: Arc::clone(effects.entropy()),
        monotonic: Arc::clone(effects.monotonic()),
        catalog_metrics: metrics,
        execution_observer: None,
        tracer: None,
        scan_fragmenter: None,
        side_indexes: default_side_indexes().expect("built-in side-index plug-ins have distinct KindIds"),
        external_tables: Arc::new(rtdb_query::ExternalTables::empty()),
    }
}

pub async fn open(options: NodeOptions, services: NodeServices) -> Result<(Node, NodeDriver)> {
    let memory = MemoryBudget::new(options.execution_memory_bytes);
    open_with_memory(options, services, memory).await
}

pub async fn open_with_memory(
    options: NodeOptions, services: NodeServices, memory: Arc<MemoryBudget>,
) -> Result<(Node, NodeDriver)> {
    let assembly = RuntimeAssembly {
        write_resolver: |input| Arc::new(rtdb_resolve::SqlResolve::new(rtdb_resolve::ResolveContext {
            database: input.database,
            storage: Arc::clone(input.files.engine_files()),
            memory: input.memory,
            query_options: input.query_options,
            embedded: &rtdb_xtql::Xtql,
            side_indexes: input.side_indexes,
            cancellation: input.cancellation,
            default_tz: input.default_timezone,
            execution_observer: input.execution_observer,
            tracer: input.tracer,
        })),
    };
    Node::open_with_memory(options, services, memory, assembly).await
}

/// Opens the session node runtime and installs its sealed serving role (`ReadWrite` or `StatelessAnalytical`).
pub async fn open_with_role(
    options: NodeOptions,
    services: NodeServices,
    memory: Arc<MemoryBudget>,
    role: rtdb_database::serving::ServingRole,
) -> Result<(Node, NodeDriver)> {
    let (node, driver) = open_with_memory(options, services, memory).await?;
    Ok((node.with_serving_role(role), driver))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_lang::{Resolved, ScalarId};

    #[test]
    fn the_assembly_registers_side_index_plugins_and_row_local_scalars() {
        let plugins = default_side_indexes().expect("default side-index plug-ins assemble cleanly");
        assert!(plugins.get(&rtdb_schema_vocab::index_declaration::SEARCH_KIND).is_some());
        assert!(plugins.get(&rtdb_format::vector_index_spec::VECTOR_KIND).is_some());
        assert!(plugins.get(&rtdb_format::spatial_index_spec::SPATIAL_KIND).is_some());
        assert!(plugins.get(&rtdb_format::ordered_index_key::ORDERED_KIND).is_some());

        let catalog = default_function_catalog().expect("default function catalog assembles cleanly");
        assert_eq!(catalog.resolve("match"), Some(Resolved::Scalar(ScalarId::Match)));
        assert_eq!(catalog.resolve("search_score"), Some(Resolved::Scalar(ScalarId::SearchScore)));
        assert_eq!(catalog.resolve("search_length"), Some(Resolved::Scalar(ScalarId::SearchLength)));
        assert_eq!(catalog.resolve("search_token_count"), Some(Resolved::Scalar(ScalarId::SearchTokenCount)));
        assert_eq!(catalog.resolve("search_terms"), Some(Resolved::Scalar(ScalarId::SearchTerms)));
        assert_eq!(catalog.resolve("search_term_matches"), Some(Resolved::Scalar(ScalarId::SearchTermMatches)));
        assert_eq!(catalog.resolve("cosine_distance"), Some(Resolved::Scalar(ScalarId::CosineDistance)));
        assert_eq!(catalog.resolve("cosine_distance_f32"), Some(Resolved::Scalar(ScalarId::CosineDistanceF32)));
        assert_eq!(catalog.resolve("spatial_match"), Some(Resolved::Scalar(ScalarId::SpatialMatch)));
        assert_eq!(catalog.resolve("spatial_distance"), Some(Resolved::Scalar(ScalarId::SpatialDistance)));
    }
}
