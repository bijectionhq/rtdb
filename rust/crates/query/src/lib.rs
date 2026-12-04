mod accelerate;
#[doc(hidden)]
pub mod rank_cutoff;
mod ranking;
#[doc(hidden)]
pub use ranking::{QueryRanking, QueryWinners, RankOutcome, RankSource, RankWork, VerifiedRankRow, run_rank_partition};
mod aggregate;
mod context;
mod read_capture;
mod read_set;
pub use read_set::{
    CountRange, KeySeek, OrderedWork, RangeSeek, ReadKey, ReadSet, TableWork, UNORDERED_ID, entities_ever, prefetch, projected_basis, range_work,
    seek_ranges,
};
mod label_scope;
mod cell_opener;
pub use label_scope::LabelFilter;
pub use cell_opener::{CellOpener, OpenRow, Opened};
mod parameters;
pub use parameters::BoundParameters;
mod cursor;
mod runtime_schema;
mod compiled;
mod operators;
mod set_keys;
mod scalar_key;
mod limit_bounds;
mod list;
mod column_table;
#[cfg(test)]
mod column_table_tests;
#[cfg(test)]
mod list_tests;
mod join;
mod join_key;
mod pushdown;
mod sort;
mod window;
mod scan;
#[doc(hidden)]
pub use scan::{trie_row_count_up_to, visit_trie_iids};
#[doc(hidden)]
pub use scan::{ErasedPages, erased_pages_of, predicate_iids_of, visit_full_trie_events, visit_projected_data_events, visit_trie_events, visit_trie_headers_of};
mod fragment;
mod columnar;
mod cosine;
mod page_metadata;
mod scan_tasks;
mod spill;
mod patch;
mod system_schema;
mod system;
mod inspection;
mod trace;
mod settings;
mod shared_plans;
mod shared_plan_entries;
pub use shared_plans::{SharedPlan, SharedPlanCacheStats, SharedPlanKey, SharedPlans};
pub use settings::{SnapshotAdmission, SnapshotTokenIssuer, SqlSnapshotView};
mod pages;
mod analysis;
mod batch_join;
mod explain;
mod optimize;
mod materialized;
mod cross;
mod query_cpu;
mod join_storage;
mod join_spill;
mod mark;

pub use accelerate::{CandidateIids, CandidateScores, CandidateVerifier, ConstantEvaluator, FileMatches, IidScope, LiveSearchTerms, MatchAnswers, PreparedSearchQuery, OrderedBatches, OrderedCandidates, OrderedScan, ResolvedSearchRow, ScanAccelerator, ScanRequest, ScanSelection, SearchRowLocation, SnapshotRow};
pub use accelerate::{LocatedHistoryEvent, OrderedIidBuffer, resolve_located_point};
mod entity_history;
pub use entity_history::{HistoryObject, table_point_rows, uncovered_history_iids};
pub use read_capture::{AdmittedDatabase, ErasureWitness, ReadAdmission};
pub use context::{CatalogSnapshot, DatabaseSnapshot, OrderedIndexInventory, OrderedIndexStorage, QueryContext, QueryDeliveryGuard, QueryOptions, StatementResidency};
pub use fragment::{FragmentBytes, FragmentDepth, FragmentReply, FragmentOrigin, ScanFragment, ScanFragmenter, TriePrefix, evaluate_fragment, evaluate_fragment_retained};
pub use cursor::{PreparedQuery, QueryCursor, encoding_ordered_batch};
pub use rtdb_storage::sealing::{DeliveryIo, current_delivery_deadline};
pub use query_cpu::QueryCpu;
pub use settings::{head_covers, unindexed_tx};
pub use runtime_schema::RuntimeSchema;
pub use runtime_schema::{allocation_bound as relation_allocation_bound, expression_bound as expression_allocation_bound};

fn invalid(code: &str, message: impl std::fmt::Display) -> rtdb_types::Anomaly {
    rtdb_types::Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}

fn cardinality_violation() -> rtdb_types::Anomaly {
    rtdb_types::Anomaly::incorrect("xtdb.single-join/cardinality-violation", "cardinality violation")
}

mod funded_control;
pub use funded_control::read_funded_control_point;
mod owned_range;
mod owned_range_order;
mod range_evidence;
pub use owned_range::{verify_owned_entity_region, verify_owned_fixed_range};
pub use range_evidence::{definition_ordinal, open_native_spatial_builds};
