use std::sync::Arc;

use rtdb_observe::CatalogMetrics;
use rtdb_auth::AuthUsers;
use rtdb_session::node_runtime::{Node, NodeDriver, NodeOptions, NodeServices, RuntimeAssembly};
use rtdb_tx::transaction_api::TransactionAuthorization;
use {rtdb_budget::memory::MemoryBudget, rtdb_value::error::Result};

struct VectorRouterRecords;

#[async_trait::async_trait]
impl rtdb_vector::RouterRecords for VectorRouterRecords {
    async fn committed(
        &self, context: &rtdb_query_scan::side_index::PartitionReadContext<'_>,
        admission: &mut rtdb_fold_persisted::catalog::Admission,
    ) -> Result<Vec<rtdb_typed::index::router::CommittedRouter>> {
        let read = context.partition.read();
        rtdb_database::ordered_reads::committed_vector_routers(read.head(), context.storage, read.cut(), admission).await
    }
}

/// The immutable row-local function catalog assembled at host startup with built-ins and side-index scalars.
pub fn default_function_catalog() -> Result<Arc<rtdb_lang::FunctionCatalog>> {
    let catalog = rtdb_lang::FunctionCatalogBuilder::with_builtins()
        .register_plugin_scalars(rtdb_search::scalar_defs())
        .register_plugin_scalars(rtdb_spatial::scalar_defs())
        .register_plugin_scalars(rtdb_vector::scalar_defs())
        .build()?;
    Ok(Arc::new(catalog))
}

/// The immutable side-index plug-in registry assembled at host startup. Its decline policy posts damaged artefacts
/// to a fresh repair mailbox, which the host hands to the node's storage domain (`default_derived_kinds`) so the
/// domain's derived builds rebuild them (K-18, K-20).
pub fn default_side_indexes() -> Result<Arc<rtdb_query::SideIndexes>> {
    let policy = Arc::new(rtdb_query::DeclinePolicy::new(
        Arc::new(rtdb_query::DeclineCounts::default()),
        Some(crate::resources::logged_incidents()),
        Arc::new(rtdb_fold_persisted::derived::DerivedRepairs::default()),
    ));
    Ok(Arc::new(
        rtdb_query::SideIndexes::new([
            rtdb_search::search_plugin(),
            rtdb_vector::vector_plugin(Arc::new(VectorRouterRecords)),
            rtdb_spatial::spatial_plugin(),
            rtdb_ordered_index::ordered_index_plugin(),
        ])?
        .with_decline_policy(policy),
    ))
}

/// The derived builder ports of the default side-index plug-ins, which a placed domain's writers build beside the
/// intrinsic entity history (K-20, K-21), draining `repairs`: the mailbox the serving node's decline policy posts to.
/// The typed store owns the domain's index projections, so maintenance materializes every section its indexes lack
/// (wave 46 I1, I5).
pub fn default_derived_kinds(
    repairs: Arc<rtdb_fold_persisted::derived::DerivedRepairs>,
) -> Result<rtdb_fold_persisted::derived::DerivedKinds> {
    Ok(rtdb_fold_persisted::derived::DerivedKinds::new(default_side_indexes()?.builders())?.with_repairs(repairs)
        .with_sections(Arc::new(rtdb_tx::typed::derive::TypedProjections)))
}

pub fn local_services(authorization: Arc<dyn TransactionAuthorization>, users: Arc<dyn AuthUsers>, metrics: Arc<dyn CatalogMetrics>) -> NodeServices {
    NodeServices { transaction_authorization: authorization, clock: Arc::new(rtdb_effects::system::SystemEffects::new()), cpu: Some(Arc::new(rtdb_effects::system::SystemEffects::new())), entropy: Some(Arc::new(rtdb_effects::system::SystemEffects::new())), monotonic: Arc::new(rtdb_effects::system::SystemEffects::new()), catalog_users: users, catalog_metrics: metrics, execution_observer: None, tracer: None,
        scan_fragmenter: None,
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

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_lang::{Resolved, ScalarId};

    #[test]
    fn host_assembly_registers_side_index_plugins_and_row_local_scalars() {
        let plugins = default_side_indexes().expect("default side-index plug-ins assemble cleanly");
        assert!(plugins.get(&rtdb_fold_persisted::index::sql::SEARCH_KIND).is_some());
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

    #[test]
    fn the_storage_domain_drains_the_repair_mailbox_the_serving_decline_policy_posts_to() {
        let side_indexes = default_side_indexes().unwrap();
        let repairs = Arc::clone(side_indexes.decline_policy().repairs());
        let kinds = default_derived_kinds(Arc::clone(&repairs)).unwrap();
        assert!(Arc::ptr_eq(kinds.repairs(), &repairs));
        assert!(!Arc::ptr_eq(default_side_indexes().unwrap().decline_policy().repairs(), &repairs));
    }
}
