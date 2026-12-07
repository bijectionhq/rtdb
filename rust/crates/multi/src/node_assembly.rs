mod ordered_index_runtime;

use std::sync::Arc;

use rtdb_fold_persisted::PartitionValue;
use rtdb_observe::CatalogMetrics;
use rtdb_plan::CatalogUsers;
use rtdb_session::node_runtime::{Node, NodeDriver, NodeOptions, NodeServices, RuntimeAssembly};
use rtdb_tx::transaction_api::TransactionAuthorization;
use {rtdb_budget::{runtime::HostClock, memory::MemoryBudget}, rtdb_value::error::Result};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SearchFileFormat {
    #[default]
    Paged,
    Tree,
    Packed,
    Logical,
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

/// The side-index plug-ins a node installs by default.
pub fn default_artefact_kinds(format: SearchFileFormat) -> Vec<Arc<dyn rtdb_fold_persisted::derived::ArtefactKind<PartitionValue>>> {
    default_search(format).artefact_kinds.into_iter().chain([
        Arc::new(rtdb_spatial::SpatialArtefacts::new(&rtdb_unit_store::artefact_io::LocalArtefactStager)) as Arc<dyn rtdb_fold_persisted::derived::ArtefactKind<PartitionValue>>,
        Arc::new(rtdb_vector::VectorArtefacts::new(&rtdb_unit_store::artefact_io::LocalArtefactStager)) as Arc<dyn rtdb_fold_persisted::derived::ArtefactKind<PartitionValue>>,
        Arc::new(rtdb_ordered_index::OrderedIndexArtefacts::new(&rtdb_unit_store::artefact_io::LocalArtefactStager, ordered_index_runtime::RUNTIME)) as Arc<dyn rtdb_fold_persisted::derived::ArtefactKind<PartitionValue>>,
    ]).collect()
}

fn default_search(format: SearchFileFormat) -> SearchServices {
    let bytes = 256 << 20;
    let runtime = match format {
        SearchFileFormat::Paged => rtdb_search::SearchRuntime::new(bytes, &rtdb_unit_store::artefact_io::LocalArtefactStager),
        SearchFileFormat::Tree => rtdb_search::SearchRuntime::with_tree_files(bytes, &rtdb_unit_store::artefact_io::LocalArtefactStager),
        SearchFileFormat::Packed => rtdb_search::SearchRuntime::with_search_packs(bytes, &rtdb_unit_store::artefact_io::LocalArtefactStager),
        SearchFileFormat::Logical => rtdb_search::SearchRuntime::with_logical_search(bytes, &rtdb_unit_store::artefact_io::LocalArtefactStager),
    };
    SearchServices { artefact_kinds: vec![runtime.artefacts(rtdb_unit_store::search_staging::SearchStaging::Unavailable)], indexes: vec![runtime.accelerator()] }
}
struct SearchServices { artefact_kinds: Vec<Arc<dyn rtdb_fold_persisted::derived::ArtefactKind<PartitionValue>>>, indexes: Vec<Arc<dyn rtdb_query::IndexAccess>> }
pub fn local_services(authorization: Arc<dyn TransactionAuthorization>, users: Arc<dyn CatalogUsers>, metrics: Arc<dyn CatalogMetrics>, runtime_clock: &'static dyn rtdb_budget::runtime::HostClock) -> NodeServices {
    local_services_with_search_format(authorization, users, metrics, SearchFileFormat::default(), runtime_clock)
}

pub fn local_services_with_search_format(authorization: Arc<dyn TransactionAuthorization>,
    users: Arc<dyn CatalogUsers>, metrics: Arc<dyn CatalogMetrics>, format: SearchFileFormat, runtime_clock: &'static dyn rtdb_budget::runtime::HostClock) -> NodeServices {
    local_services_with_artefacts(authorization, users, metrics, format, runtime_clock).0
}

/// The node's query services and the corresponding artefacts for a local placed writer.
pub fn local_services_with_artefacts(authorization: Arc<dyn TransactionAuthorization>,
    users: Arc<dyn CatalogUsers>, metrics: Arc<dyn CatalogMetrics>, format: SearchFileFormat, runtime_clock: &'static dyn rtdb_budget::runtime::HostClock,
) -> (NodeServices, Vec<Arc<dyn rtdb_fold_persisted::derived::ArtefactKind<PartitionValue>>>) {
    let search = default_search(format);
    let artefact_kinds: Vec<_> = search.artefact_kinds.into_iter().chain([
        Arc::new(rtdb_spatial::SpatialArtefacts::new(&rtdb_unit_store::artefact_io::LocalArtefactStager)) as Arc<dyn rtdb_fold_persisted::derived::ArtefactKind<PartitionValue>>,
        Arc::new(rtdb_vector::VectorArtefacts::new(&rtdb_unit_store::artefact_io::LocalArtefactStager)) as Arc<dyn rtdb_fold_persisted::derived::ArtefactKind<PartitionValue>>,
    ]).collect();
    let services = NodeServices { transaction_authorization: authorization, clock: Arc::new(crate::host_effects::OsHost), runtime_clock, cpu: Some(Arc::new(crate::host_effects::OsHost)), entropy: Some(Arc::new(crate::host_effects::OsHost)), monotonic: Some(Arc::new(crate::host_effects::OsHost)), catalog_users: users, catalog_metrics: metrics, execution_observer: None, tracer: None,
        decision_clock: None, scan_fragmenter: None,
        indexes: search.indexes.into_iter()
            .chain([
                Arc::new(rtdb_vector::VectorAccelerator::default()) as Arc<dyn rtdb_query::IndexAccess>,
                Arc::new(rtdb_spatial::SpatialIndex),
            ]).collect(),
        side_indexes: default_side_indexes().expect("built-in side-index plug-ins have distinct KindIds"),
    };
    (services, artefact_kinds)
}

pub async fn open(options: NodeOptions, services: NodeServices) -> Result<(Node, NodeDriver)> {
    let memory = MemoryBudget::new(options.execution_memory_bytes);
    open_with_memory(options, services, memory).await
}

pub async fn open_with_memory(
    options: NodeOptions, services: NodeServices, memory: Arc<MemoryBudget>,
) -> Result<(Node, NodeDriver)> {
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
        initialize: |clock: &'static dyn HostClock| {
            rtdb_metrics::arrow_flow::install(clock);
        },
        ordered_index: || Arc::new(rtdb_ordered_index::OrderedIndexAccelerator::new(ordered_index_runtime::RUNTIME)),
        ordered_inventory: || Arc::new(rtdb_ordered_index::Inventory::new(ordered_index_runtime::RUNTIME)),
    };
    Node::open_with_memory(options, services, memory, assembly).await
}
