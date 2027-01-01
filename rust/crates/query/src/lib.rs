#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod sections;
mod bound;
pub mod changes;
pub mod client_write;
pub mod erase;
pub mod interest;
pub mod judge;
pub use rtdb_budget::row_bytes;
pub use rtdb_budget::traffic_lane::DEFAULT_MAX_CONCURRENT_SCANS;
pub mod submit;
pub mod witness_expiry;
use rtdb_domain::liveness;
#[cfg(test)]
mod view;

#[cfg(feature = "persisted")]
use std::sync::Arc;
#[cfg(feature = "persisted")]
use rtdb_budget::memory::MemoryReservation;

#[cfg(feature = "persisted")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod registry_step;

#[cfg(feature = "persisted")]
mod point_read;
#[cfg(feature = "persisted")]
mod side_indexes;
#[cfg(feature = "persisted")]
mod external;
#[cfg(feature = "persisted")]
mod external_catalog;
#[cfg(feature = "persisted")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod external_step;
#[cfg(feature = "persisted")]
mod text_score_admission;
#[cfg(feature = "persisted")]
mod text_scores;
#[cfg(feature = "persisted")]
pub use text_scores::TextStatisticsFootprint;
#[cfg(feature = "persisted")]
pub mod capture;
#[cfg(feature = "persisted")]
pub use capture::{CommittedCapture, OverlaidCapture};
#[cfg(feature = "persisted")]
pub mod context;
#[cfg(feature = "persisted")]
mod execution;
#[cfg(feature = "persisted")]
mod cursor;
#[cfg(feature = "persisted")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cursor_step;
#[cfg(feature = "persisted")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod definition_step;
#[cfg(feature = "persisted")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod definition_search_step;
#[cfg(feature = "persisted")]
mod open_columns;
#[cfg(feature = "persisted")]
pub mod operators;
#[cfg(feature = "persisted")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod limit_bounds;
#[cfg(feature = "persisted")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod snapshot_step;
#[cfg(all(test, feature = "persisted"))]
#[path = "../tests/support/mod.rs"]
mod test_support;
#[cfg(feature = "test-support")]
#[doc(hidden)]
#[path = "../tests/support/storage.rs"]
pub mod test_storage;
#[cfg(all(test, feature = "persisted"))]
mod column_table_tests;
#[cfg(all(test, feature = "persisted"))]
mod list_tests;
#[cfg(all(test, feature = "persisted"))]
mod patch_tests;
#[cfg(all(test, feature = "persisted"))]
mod materialized_tests;
#[cfg(feature = "persisted")]
mod join;
#[cfg(feature = "persisted")]
pub mod temporal_join;
#[cfg(feature = "persisted")]
mod sort;
#[cfg(feature = "persisted")]
mod scan;
pub mod scan_admission;
#[cfg(feature = "persisted")]
mod scan_budget;
#[cfg(feature = "persisted")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scan_budget_step;
#[cfg(feature = "persisted")]
pub mod catalog_relation;
#[cfg(feature = "persisted")]
mod trace;
#[cfg(feature = "persisted")]
mod analysis;
#[cfg(feature = "persisted")]
mod join_statistics;
#[cfg(feature = "persisted")]
mod query_cpu;

#[cfg(feature = "persisted")]
pub use side_indexes::SideIndexes;
#[cfg(feature = "persisted")]
pub use external_catalog::{ExternalCatalogs, ExternalFilter, ExternalPartition, ExternalScan, ExternalTableName, ExternalTableSource, ExternalTables};
#[cfg(feature = "persisted")]
pub use external_step::ExternalComparison;
#[cfg(feature = "persisted")]
pub use scan_budget::{LaneConcurrencyGate, LaneConcurrencyLimits, LaneConcurrencySnapshot, LanePermit, ScanAdmissionBudget, TrafficLane};
#[cfg(feature = "persisted")]
pub use context::{CatalogSnapshot, DatabaseSnapshot, DeliveryGuard, HeldJudgement, LostFile, MaterializedDelivery, Observation, QueryAdmission, QueryBinding, QueryContext, QueryDeliveryGuard, QueryHost, QueryOptions, ReadSettings, StatementSettings, Unguarded};
#[cfg(all(feature = "persisted", any(test, feature = "test-support")))]
pub use context::MemoryDatabase;
#[cfg(feature = "persisted")]
pub use rtdb_lang::Asker;
#[cfg(feature = "persisted")]
pub use scan::evaluate_fragment;
#[cfg(feature = "persisted")]
pub use cursor::{PreparedQuery, QueryCursor};
#[cfg(feature = "persisted")]
pub use query_cpu::QueryCpu;

#[cfg(feature = "persisted")]
fn invalid(code: rtdb_value::error::Code, message: impl rtdb_value::error::Wording) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(code, message)
}

#[cfg(feature = "persisted")]
/// The one lease of a charge that its page has not shared yet.
fn owned_charge(charge: &mut Arc<MemoryReservation>) -> rtdb_value::error::Result<&mut MemoryReservation> {
    use definition_search_step::{Lease, lease};
    match lease(Arc::get_mut(charge)) {
        Lease::Sole(charge) => Ok(charge),
        Lease::Shared => Err(invalid(crate::errors::SHARED_CHARGE, "A charge that must still change is shared")),
    }
}

#[cfg(feature = "persisted")]
/// The ordinal the definition version `key` was given when its row was applied, in the registry the read's cut holds.
pub fn definition_ordinal(
    context: &QueryContext,
    key: &rtdb_catalog::DefinitionKey,
) -> rtdb_value::error::Result<Option<u32>> {
    use rtdb_plan::Catalog;
    use definition_search_step::{definition, opened};
    let database = match opened(context.catalog.database(context.catalog.default_database())) {
        Ok(database) => database,
        Err(reply) => return registry_step::answer(reply),
    };
    let partitions = database.partitions();
    definition(partitions.len(), |index| {
        definition_step::partition(partitions, index)
            .and_then(|part| part.snapshot().table_catalog().definition_ordinal(key))
    })
}

#[cfg(feature = "persisted")]
mod index_source;
#[cfg(feature = "persisted")]
pub mod errors;
#[cfg(feature = "persisted")]
pub use index_source::open_source;
#[cfg(all(test, feature = "persisted"))]
pub(crate) use index_source::{trie_row_count_up_to, visit_trie_iids};
