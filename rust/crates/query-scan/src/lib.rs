#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]

mod fragment;
mod heap_key;
mod observation;
mod page_metadata;
mod projection;
mod scan_tasks;

pub use observation::{DiscardingScanObservation, JoinFilterBuild, JoinFilterHeaders, JoinFilterObservation,
    ScanCounts, ScanObservation, discarding_scan_observation};

pub use heap_key::{Head, OrderedHead};
pub use scan_tasks::{PageRange, SCAN_LOOK_AHEAD_TASKS, ScanTask, ScanTaskPlan};
pub use page_metadata::{PageTest, may_satisfy_not_null, page_temporal, summarize_headers};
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

pub mod visibility;
pub use visibility::{RowVisibility, expiry_instant};

mod partition;
pub use partition::{IidProbe, MetadataVisit, Page, PageSource, PartitionFilter, TextPredicate, PartitionNarrowing, PartitionRead, PartitionScan, ScanEvaluator, ScanPolicy,
    cold_archive_overlaps_scan, point_resolver};

fn invalid(code: rtdb_value::error::Code, message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(code, message.to_string())
}

mod bound_merge;
pub use bound_merge::{BoundMerge, MAX_IN_FLIGHT, OrderedHeadSource, compare_bounds};

mod scan_parts;
pub use scan_parts::{ScanPart, ScanParts, UnionParts};

pub mod basis;
pub mod coverage;
pub mod errors;

pub mod side_index;

pub use coverage::{
    ColumnEncodingFidelity, CoveredRow, IndexCoveragePlan, LateMaterializeSpec,
    ScanCoverageRequest, ScanCoverageShape, ScanIndexDescriptor, ScanIndexFilter,
    build_index_only_count_batch, build_index_only_exists_batch, build_index_only_project_batch,
    plan_scan_coverage,
};

/// Physical, instant-ordered pages at a retained cut. The consumer must
/// authorize the individual rows before projecting away label and metadata.
pub fn instant_series_pages<'a>(
    head: &'a rtdb_fold_persisted::history::DbHead,
    key: &rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesKey,
    cut: rtdb_value::coord::Version,
    first: i64,
    last: i64,
    zones: &'a rtdb_format::zone_map::ZoneMapQuery,
) -> rtdb_value::error::Result<impl Iterator<Item = rtdb_value::error::Result<arrow_array::RecordBatch>> + 'a> {
    if cut > head.head().basis.version() {
        return Err(invalid(errors::FRAGMENT_BASIS, "Instant scan cut exceeds the captured head"));
    }
    head.check_retained_version(cut)?;
    let store = head.instant_series().series_store(key);
    Ok(store.into_iter().flat_map(move |series| series.transaction_pages(first, last, cut, zones)))
}
