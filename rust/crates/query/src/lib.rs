mod accelerate;
pub mod side_index;
pub mod capture;
pub use capture::{CommittedCapture, OverlaidCapture, ReadCapture, ReadLease};
mod context;
pub use rtdb_query_scan::ReaderScope;
mod cursor;
mod operators;
mod limit_bounds;
mod list;
mod column_table;
#[cfg(test)]
mod column_table_tests;
#[cfg(test)]
mod list_tests;
mod join;
mod sort;
mod scan;
#[doc(hidden)]
mod fragment;
mod patch;
mod effect;
pub mod catalog_relation;
pub use catalog_relation::VirtualProviders;
mod trace;
mod analysis;
mod join_statistics;
mod materialized;
mod query_cpu;
mod mark;

pub use accelerate::{CandidateVerifier, ResolvedSearchRow, IndexAccess, IndexAsk, IndexSupport, MatchAsk, Narrowing, RowNarrowing, ScanRequest, SearchRowLocation};
pub use side_index::{
    DamageCause, Decline, DeclineCounts, DeclinePolicy, IndexAnswer, IndexReader, OrderedEntry, OrderedStream,
    PartitionReadContext, PartitionRoute, ReadOutcome, RepairNotice, RepairNotifier, SIDE_INDEX_DECLINE_METRIC,
    SideIndexPlugin, SideIndexes,
};
pub use accelerate::{LocatedHistoryEvent, resolve_located_point};
mod entity_history;
pub use entity_history::{HistoryObject, table_point_rows, uncovered_history_iids};
pub use context::{CatalogSnapshot, DatabaseSnapshot, QueryContext, QueryDeliveryGuard, QueryOptions, StatementPartitions, StatementResidency};
pub use fragment::{evaluate_fragment, evaluate_fragment_retained};
pub use cursor::{PreparedQuery, QueryCursor};
pub use query_cpu::QueryCpu;

fn invalid(code: &str, message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}

/// The ordinal the definition version `key` was given when its row was applied, in the registry the read's cut holds.
pub fn definition_ordinal(
    context: &QueryContext,
    key: &rtdb_fold_persisted::catalog::DefinitionKey,
) -> rtdb_value::error::Result<Option<u32>> {
    use rtdb_plan::Catalog;
    let database = context.catalog.database(context.catalog.default_database())?;
    Ok(database.partitions().iter().find_map(|snapshot| snapshot.table_catalog().definition_ordinal(key)))
}

mod index_source;
pub use index_source::{open_source, trie_row_count_up_to, visit_trie_iids};
