#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

mod fragment;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fragment_source;
mod observation;
mod page_metadata;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_round;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_range;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_skip;
mod projection;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_heads;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_stop;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scan_counts;
mod scan_tasks;

pub use observation::{DiscardingScanObservation, JoinFilterObservation, ScanObservation, discarding_scan_observation};
pub use scan_counts::{JoinFilterBuild, JoinFilterHeaders, ScanCounts};

pub use page_range::PageRange;
pub use row_heads::Head;
pub use scan_tasks::{SCAN_LOOK_AHEAD_TASKS, ScanTask, ScanTaskPlan};
pub use page_metadata::{PageTest, may_satisfy_not_null, summarize_headers};
pub use projection::{gather, gather_with_funded_columns, history_column};

mod source;
pub use source::{POINT_READ_AHEAD_WORKSPACE, PointEvent, PointPages, PointRead, PointRowRead, PointVisitor, ScanSource, check_page_order, visit_buffered_pages};

pub use fragment::{FragmentDepth, FragmentDispatch, FragmentOrigin, FragmentReply, ScanFragment, ScanFragmenter, TriePrefix, evaluate_fragment_batches};

mod range_source;
pub use range_source::{MAX_SCAN_BATCH_BYTES, OpenedRange, RangeFile, RangeMetadata, RangePageRead, RangeReadBatch};

mod iid_path;
pub use iid_path::file_iid_range;

mod candidates;

pub use candidates::{CandidateIids, IidScope};

mod point_settling;
pub use point_settling::{PointSettling, SoughtPage, resolution_order, share_a_row};

pub mod visibility;
pub use visibility::{RowVisibility, check_dropped_types, expiry_instant, index_holds_shown_rows};

mod partition;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod partition_step;
pub use partition::{IidProbe, MetadataVisit, Page, PageSource, PartitionFilter, TextPredicate, PartitionNarrowing, PartitionRead, PartitionScan, ScanEvaluator, ScanPolicy,
    cold_archive_overlaps_scan, point_resolver};

fn invalid(code: rtdb_value::error::Code, message: impl rtdb_value::error::Wording) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(code, message)
}

mod bound_merge;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bound_tie;
pub use bound_merge::{BoundMerge, MAX_IN_FLIGHT, OrderedHeadSource, compare_bounds};

mod scan_parts;
pub use scan_parts::{ScanPart, ScanParts, UnionParts};

pub mod basis;
pub mod errors;

pub mod side_index;
