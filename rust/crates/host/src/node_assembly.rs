use std::sync::Arc;

use rtdb_observe::CatalogMetrics;
use rtdb_auth::AuthUsers;
use rtdb_session::node_runtime::{Node, NodeDriver, NodeOptions, NodeServices, RuntimeAssembly};
use rtdb_tx::transaction_api::TransactionAuthorization;
use {rtdb_budget::memory::MemoryBudget, rtdb_value::error::Result};

/// The immutable row-local function catalog assembled at host startup with built-ins and side-index scalars.
pub fn default_function_catalog() -> Result<Arc<rtdb_lang::FunctionCatalog>> {
    let catalog = rtdb_lang::FunctionCatalogBuilder::with_builtins()
        .register_plugin_scalars(rtdb_search::scalar_defs())
        .register_plugin_scalars(rtdb_spatial::scalar_defs())
        .register_plugin_scalars(rtdb_vector::scalar_defs())
        .build()?;
    Ok(Arc::new(catalog))
}

/// The immutable side-index plug-in registry assembled at host startup.
pub fn default_side_indexes() -> Result<Arc<rtdb_query::SideIndexes>> {
    Ok(Arc::new(rtdb_query::SideIndexes::new([
        rtdb_search::search_plugin(),
        rtdb_vector::vector_plugin(),
        rtdb_spatial::spatial_plugin(),
        rtdb_ordered_index::ordered_index_plugin(),
    ])?))
}

/// The derived builder ports of the default side-index plug-ins, which a placed domain's writers build beside the
/// intrinsic entity history (K-20, K-21).
pub fn default_derived_kinds() -> Result<rtdb_fold_persisted::derived::DerivedKinds> {
    rtdb_fold_persisted::derived::DerivedKinds::new(default_side_indexes()?.builders())
}

fn default_search() -> Arc<dyn rtdb_query::IndexAccess> {
    rtdb_search::SearchRuntime::new(256 << 20, &rtdb_unit_store::artefact_io::LocalArtefactStager).accelerator()
}

pub fn local_services(authorization: Arc<dyn TransactionAuthorization>, users: Arc<dyn AuthUsers>, metrics: Arc<dyn CatalogMetrics>) -> NodeServices {
    NodeServices { transaction_authorization: authorization, clock: Arc::new(rtdb_effects::system::SystemEffects::new()), cpu: Some(Arc::new(rtdb_effects::system::SystemEffects::new())), entropy: Some(Arc::new(rtdb_effects::system::SystemEffects::new())), monotonic: Arc::new(rtdb_effects::system::SystemEffects::new()), catalog_users: users, catalog_metrics: metrics, execution_observer: None, tracer: None,
        scan_fragmenter: None,
        indexes: [default_search()].into_iter()
            .chain([
                Arc::new(rtdb_vector::VectorAccelerator::default()) as Arc<dyn rtdb_query::IndexAccess>,
                Arc::new(rtdb_spatial::SpatialIndex),
            ]).collect(),
        side_indexes: default_side_indexes().expect("built-in side-index plug-ins have distinct KindIds"),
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

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_lang::{Resolved, ScalarId};

    #[test]
    fn host_assembly_registers_side_index_plugins_and_row_local_scalars() {
        let plugins = default_side_indexes().expect("default side-index plug-ins assemble cleanly");
        assert!(plugins.get(&rtdb_search::SEARCH_KIND).is_some());
        assert!(plugins.get(&rtdb_vector::VECTOR_KIND).is_some());
        assert!(plugins.get(&rtdb_spatial::SPATIAL_KIND).is_some());
        assert!(plugins.get(&rtdb_ordered_index::ORDERED_KIND).is_some());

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
