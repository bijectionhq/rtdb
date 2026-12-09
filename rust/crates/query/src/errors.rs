//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{BusyKind, Code, FaultKind, IncorrectKind, InterruptedKind, Kind, UnsupportedKind, UnavailableKind};

pub const SCAN_SCOPE: Code = Code::new(
    "rtdb.owned/scan-scope",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const CANCELLED: Code = Code::new(
    "rtdb.query/cancelled",
    Kind::Interrupted(InterruptedKind::Cancelled),
);
pub const CATALOG_ALLOCATION_BOUND: Code = Code::new(
    "rtdb.query/catalog-allocation-bound",
    Kind::Fault(FaultKind::Internal),
);
pub const CATALOG_INSPECTION_UNAVAILABLE: Code = Code::new(
    "rtdb.query/catalog-inspection-unavailable",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const CATALOG_RUNTIME_UNAVAILABLE: Code = Code::new(
    "rtdb.query/catalog-runtime-unavailable",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const CATALOG_TABLE: Code = Code::new(
    "rtdb.query/catalog-table",
    Kind::Fault(FaultKind::Internal),
);
pub const CORRUPT_STATISTICS: Code = Code::new(
    "rtdb.query/corrupt-statistics",
    Kind::Fault(FaultKind::Internal),
);
pub const CPU_TIME_UNMEASURABLE: Code = Code::new(
    "rtdb.query/cpu-time-unmeasurable",
    Kind::Unsupported(UnsupportedKind::Unsupported),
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
pub const POINT_PAGE_ROWS: Code = Code::new(
    "rtdb.query/point-page-rows",
    Kind::Fault(FaultKind::Internal),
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
pub const UNRETAINED: Code = Code::new(
    "rtdb/unretained",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
