mod fragment;
mod heap_key;
mod identity;
mod page_metadata;
mod projection;
mod scan_tasks;

pub use heap_key::{Head, OrderedHead};
pub use scan_tasks::{PageRange, SCAN_LOOK_AHEAD_TASKS, ScanTask, ScanTaskPlan};
pub use identity::{IdentityParameters, id_selection};
pub use page_metadata::{PageTest, may_have_date64, may_satisfy_not_null, page_temporal, summarize_headers};
pub use projection::{gather, gather_with_funded_columns, history_column, resolved_match_column, resolved_text};

mod source;
pub use source::{POINT_READ_AHEAD_WORKSPACE, PointEvent, PointPages, PointRead, PointRowRead, PointVisitor, ScanPage, ScanSource, check_page_order, visit_buffered_pages};

pub use fragment::{FragmentBytes, FragmentDepth, FragmentDispatch, FragmentOrigin, FragmentReply, ScanFragment, ScanFragmenter, TriePrefix, decode_batches, decode_batches_observed, encode_batch};

mod range_source;
pub use range_source::{DecodedRangePage, MAX_SCAN_BATCH_BYTES, OpenedRange, RangeFile, RangeMetadata, RangePageRead, RangeReadBatch};

mod iid_path;
pub use iid_path::{MAX_IID_DEPTH, file_iid_range, path_contains, path_range};
pub use source::point_cancelled;

mod candidates;
mod matches;
mod ordered;
mod ranking;

// The proof harness mounts this source at its current path.
#[path = "../../query/src/rank_cutoff.rs"]
pub mod rank_cutoff;

pub use candidates::{CandidateIids, IidScope, OrderedIidBuffer};
pub use matches::{ConstantEvaluator, FileMatches, MatchAnswers, PreparedSearchQuery};
pub use ordered::{OrderedBatches, OrderedCandidates, OrderedScan};
pub use ranking::{QueryRanking, QueryWinners, RankOutcome, RankSource, RankWork, RankedRow, run_rank_partition};

#[cfg(test)]
mod fragment_contract;
