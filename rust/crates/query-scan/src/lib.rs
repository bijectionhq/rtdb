mod fragment;
mod heap_key;
mod identity;
mod page_metadata;
mod projection;
mod scan_tasks;

pub use heap_key::{Head, OrderedHead};
pub use scan_tasks::{PageRange, SCAN_LOOK_AHEAD_TASKS, ScanTask, ScanTaskPlan};
pub use identity::{IdentityParameters, id_selection, row_selection, scan_places};
mod route;
pub use route::{PartitionShare, ReadRoute, read_route};
pub use page_metadata::{PageTest, may_satisfy_not_null, page_temporal, summarize_headers};
pub use projection::{gather, gather_with_funded_columns, history_column, resolved_match_column, resolved_text};

mod source;
pub use source::{POINT_READ_AHEAD_WORKSPACE, PointEvent, PointPages, PointRead, PointRowRead, PointVisitor, ScanPage, ScanSource, check_page_order, visit_buffered_pages};

pub use fragment::{FragmentDepth, FragmentDispatch, FragmentOrigin, FragmentReply, ScanFragment, ScanFragmenter, TriePrefix};

mod range_source;
pub use range_source::{DecodedRangePage, MAX_SCAN_BATCH_BYTES, OpenedRange, RangeFile, RangeMetadata, RangePageRead, RangeReadBatch};

mod iid_path;
pub use iid_path::file_iid_range;

mod candidates;
mod matches;
mod ordered;
mod ranking;

pub mod rank_cutoff;

pub use candidates::{CandidateIids, IidScope, OrderedIidBuffer};
pub use matches::{ConstantEvaluator, FileMatches, MatchAnswers, PreparedSearchQuery};
pub use ordered::{OrderedBatches, OrderedCandidates, OrderedScan};
pub use ranking::{QueryRanking, QueryWinners, RankOutcome, RankSource, RankWork, RankedRow, run_rank_partition};

mod partition;
pub use partition::{IidProbe, MetadataVisit, Page, PageSource, PartitionFilter, PartitionNarrowing, PartitionRead, PartitionScan, ScanEvaluator, ScanHistory, ScanPolicy,
    ProjectionEvidence, RankProjection, ScanMatch, live_match, point_resolver, projects_archive_history, projects_retained_metadata};

mod scores;
pub use scores::{CandidateScores, LiveSearchTerms, SnapshotRow};

fn invalid(code: &str, message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}

mod scan_parts;
pub use scan_parts::{ScanPart, ScanParts};

mod retained_metadata;
pub use retained_metadata::has_retained_metadata;

pub mod basis;
