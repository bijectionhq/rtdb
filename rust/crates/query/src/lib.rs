mod accelerate;
pub mod side_index;
mod ranking;
#[doc(hidden)]
pub use ranking::VerifiedRankRow;
mod context;
mod read_capture;
mod label_scope;
pub use label_scope::LabelFilter;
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
mod point_trace;
mod settings;
pub use settings::{SnapshotAdmission, SnapshotTokenIssuer, SqlSnapshotView};
mod analysis;
mod join_statistics;
mod materialized;
mod query_cpu;
mod mark;

pub use accelerate::{CandidateVerifier, ResolvedSearchRow, IndexAccess, IndexAsk, IndexSupport, MatchAsk, Narrowing, OrderedAsk, RankedNarrowing, RowNarrowing, ScanRequest, SearchRowLocation};
pub use side_index::{
    DamageCause, Decline, DeclineCounts, DeclinePolicy, IndexAnswer, IndexReader, OrderedEntry, OrderedStream,
    PartitionReadContext, PartitionRoute, ReadOutcome, RepairNotice, RepairNotifier, SIDE_INDEX_DECLINE_METRIC,
    SideIndexPlugin, SideIndexes,
};
pub use accelerate::{LocatedHistoryEvent, resolve_located_point};
mod entity_history;
pub use entity_history::{HistoryObject, table_point_rows, uncovered_history_iids};
pub use read_capture::{AdmittedDatabase, ErasureWitness, ReadAdmission};
pub use context::{CatalogSnapshot, DatabaseSnapshot, QueryContext, QueryDeliveryGuard, QueryOptions, StatementPartitions, StatementResidency};
pub use fragment::{evaluate_fragment, evaluate_fragment_retained};
pub use cursor::{PreparedQuery, QueryCursor};
pub use query_cpu::QueryCpu;
pub use settings::{head_covers, unindexed_tx};

fn invalid(code: &str, message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}

mod funded_control;
pub use funded_control::read_funded_control_point;
mod owned_range;
mod owned_range_order;
mod range_evidence;
pub use owned_range::{verify_owned_entity_region, verify_owned_fixed_range};
pub use range_evidence::definition_ordinal;

mod index_source;
pub use index_source::{open_source, trie_row_count_up_to, visit_trie_iids};
