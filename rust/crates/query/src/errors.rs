//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{BusyKind, Code, FaultKind, IncorrectKind, InterruptedKind, Kind, UnsupportedKind, UnavailableKind};

pub const DEFINITIONS_UNREAD: Code = Code::new(
    "rtdb.query/definitions-unread",
    Kind::Fault(FaultKind::Internal),
);
pub const SCAN_SCOPE: Code = Code::new(
    "rtdb.owned/scan-scope",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const CANCELLED: Code = Code::new(
    "rtdb.query/cancelled",
    Kind::Interrupted(InterruptedKind::Cancelled),
);
pub const DEADLINE_EXCEEDED: Code = Code::new(
    "rtdb.query/deadline-exceeded",
    Kind::Interrupted(InterruptedKind::DeadlineExceeded),
);
pub const CATALOG_ALLOCATION_BOUND: Code = Code::new(
    "rtdb.query/catalog-allocation-bound",
    Kind::Fault(FaultKind::Internal),
);
pub const CATALOG_RUNTIME_UNAVAILABLE: Code = Code::new(
    "rtdb.query/catalog-runtime-unavailable",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const CORRUPT_STATISTICS: Code = Code::new(
    "rtdb.query/corrupt-statistics",
    Kind::Fault(FaultKind::Internal),
);
pub const CPU_TIME_UNMEASURABLE: Code = Code::new(
    "rtdb.query/cpu-time-unmeasurable",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
/// The charge of a page that must still change has another holder.
pub const SHARED_CHARGE: Code = Code::new(
    "rtdb.query/shared-charge",
    Kind::Fault(FaultKind::Internal),
);
pub const EXTERNAL_BATCH: Code = Code::new(
    "rtdb.query/external-batch",
    Kind::Fault(FaultKind::Internal),
);
pub const EXTERNAL_TABLE: Code = Code::new(
    "rtdb.query/external-table",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const FRAGMENT_PARTITIONS: Code = Code::new(
    "rtdb.query/fragment-partitions",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const NO_PARTITION: Code = Code::new(
    "rtdb.query/no-partition",
    Kind::Fault(FaultKind::Internal),
);
pub const PAGE_IID: Code = Code::new(
    "rtdb.query/page-iid",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PAGE_ROWS: Code = Code::new(
    "rtdb.query/page-rows",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PARTITION_TABLE_OID: Code = Code::new(
    "rtdb.query/partition-table-oid",
    Kind::Fault(FaultKind::Internal),
);
pub const PLAN_SIZE: Code = Code::new(
    "rtdb.query/plan-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const POINT_PAGE: Code = Code::new(
    "rtdb.query/point-page",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const POINT_ROW: Code = Code::new(
    "rtdb.query/point-row",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const DUPLICATE_KIND: Code = Code::new(
    "rtdb.side-index/duplicate-kind",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const KIND_MISMATCH: Code = Code::new(
    "rtdb.side-index/kind-mismatch",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const RESERVED_KIND: Code = Code::new(
    "rtdb.side-index/reserved-kind",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const QUERY_CPU_EXHAUSTED: Code = Code::new(
    "rtdb/query-cpu-exhausted",
    Kind::Busy(BusyKind::ResourceExhausted),
);
pub const QUERY_CPU_LIMIT: Code = Code::new(
    "rtdb/query-cpu-limit",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ANALYSIS_INPUT: Code = Code::new(
    "rtdb.query/analysis-input",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ANALYSIS_SIZE: Code = Code::new(
    "rtdb.query/analysis-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ANALYSIS_STATE: Code = Code::new(
    "rtdb.query/analysis-state",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ARTEFACT_SIZE: Code = Code::new(
    "rtdb.query/artefact-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const BATCH_SIZE: Code = Code::new(
    "rtdb.query/batch-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const CATALOG_LAYOUT: Code = Code::new(
    "rtdb.query/catalog-layout",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const CATALOG_RUNTIME: Code = Code::new(
    "rtdb.query/catalog-runtime",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const CATALOG_SIZE: Code = Code::new(
    "rtdb.query/catalog-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const COLUMN_PLAN: Code = Code::new(
    "rtdb.query/column-plan",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_OPTIONS: Code = Code::new(
    "rtdb.query/invalid-options",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const JOIN_KIND: Code = Code::new(
    "rtdb.query/join-kind",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const JOIN_SIZE: Code = Code::new(
    "rtdb.query/join-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MATERIALIZED_BINDING: Code = Code::new(
    "rtdb.query/materialized-binding",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MISSING_DEFAULT_DATABASE: Code = Code::new(
    "rtdb.query/missing-default-database",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MISSING_PARAMETER: Code = Code::new(
    "rtdb.query/missing-parameter",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MISSING_RELATION: Code = Code::new(
    "rtdb.query/missing-relation",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MISSING_TABLE: Code = Code::new(
    "rtdb.query/missing-table",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const NOT_A_QUERY: Code = Code::new(
    "rtdb.query/not-a-query",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const OPERATOR_SIZE: Code = Code::new(
    "rtdb.query/operator-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const OPERATOR_TEMPLATE: Code = Code::new(
    "rtdb.query/operator-template",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PARAMETER_COUNT: Code = Code::new(
    "rtdb.query/parameter-count",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PARAMETER_SIZE: Code = Code::new(
    "rtdb.query/parameter-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ROW_RESERVATION: Code = Code::new(
    "rtdb.query/row-reservation",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ROW_SIZE: Code = Code::new(
    "rtdb.query/row-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ROW_WIDTH: Code = Code::new(
    "rtdb.query/row-width",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SCAN_FILTER_SIZE: Code = Code::new(
    "rtdb.query/scan-filter-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SCAN_SIZE: Code = Code::new(
    "rtdb.query/scan-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SORT_KEY: Code = Code::new(
    "rtdb.query/sort-key",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const STALE_PLAN: Code = Code::new(
    "rtdb.query/stale-plan",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const WINDOW_INPUT: Code = Code::new(
    "rtdb.query/window-input",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TEMPORAL_JOIN_INPUT: Code = Code::new(
    "rtdb.query/temporal-join-input",
    Kind::Incorrect(IncorrectKind::Invalid),
);
