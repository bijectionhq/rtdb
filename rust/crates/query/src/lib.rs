#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

use std::sync::Arc;

use rtdb_budget::memory::MemoryReservation;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod registry_step;

mod point_read;
mod side_indexes;
mod external;
mod text_score_admission;
mod text_scores;
pub use text_scores::TextStatisticsFootprint;
pub mod sections;
pub mod capture;
pub use capture::{CommittedCapture, OverlaidCapture};
pub mod context;
mod execution;
mod cursor;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cursor_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod definition_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod definition_search_step;
mod operators;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod limit_bounds;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod snapshot_step;
#[cfg(test)]
#[path = "../tests/support/mod.rs"]
mod test_support;
#[cfg(test)]
mod column_table_tests;
#[cfg(test)]
mod list_tests;
#[cfg(test)]
mod patch_tests;
#[cfg(test)]
mod materialized_tests;
mod join;
pub mod temporal_join;
mod sort;
mod scan;
pub mod scan_admission;
pub mod catalog_relation;
mod trace;
mod analysis;
mod join_statistics;
mod query_cpu;

pub use side_indexes::SideIndexes;
pub use external::{ExternalComparison, ExternalCatalogs, ExternalFilter, ExternalPartition, ExternalScan, ExternalTableName, ExternalTableSource, ExternalTables};
pub use scan_admission::{LaneConcurrencyGate, LaneConcurrencyLimits, LaneConcurrencySnapshot, LanePermit, ScanAdmissionBudget, TrafficLane};
pub use context::{CatalogSnapshot, DatabaseSnapshot, DeliveryGuard, HeldJudgement, LostFile, MaterializedDelivery, Observation, QueryAdmission, QueryBinding, QueryContext, QueryDeliveryGuard, QueryHost, QueryOptions, ReadSettings, StatementSettings, Unguarded};
#[cfg(any(test, feature = "test-support"))]
pub use context::MemoryDatabase;
pub use rtdb_lang::Asker;
pub use scan::evaluate_fragment;
pub use cursor::{PreparedQuery, QueryCursor};
pub use query_cpu::QueryCpu;

fn invalid(code: rtdb_value::error::Code, message: impl rtdb_value::error::Wording) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(code, message)
}

/// The one lease of a charge that its page has not shared yet.
fn owned_charge(charge: &mut Arc<MemoryReservation>) -> rtdb_value::error::Result<&mut MemoryReservation> {
    use definition_search_step::{Lease, lease};
    match lease(Arc::get_mut(charge)) {
        Lease::Sole(charge) => Ok(charge),
        Lease::Shared => Err(invalid(crate::errors::SHARED_CHARGE, "A charge that must still change is shared")),
    }
}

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

mod index_source;
pub mod errors;
pub use index_source::open_source;
#[cfg(test)]
pub(crate) use index_source::{trie_row_count_up_to, visit_trie_iids};
