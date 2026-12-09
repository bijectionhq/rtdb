//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, FaultKind, IncorrectKind, Kind, LimitKind, NotFoundKind};

pub const UNKNOWN_DB: Code = Code::new(
    "rtdb.cell/unknown-db",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const OVERFLOW_ERROR: Code = Code::new(
    "rtdb.lang/overflow-error",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TYPE_ERROR: Code = Code::new(
    "rtdb.lang/type-error",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const AMBIGUOUS_COLUMN: Code = Code::new(
    "rtdb.plan/ambiguous-column",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const AMBIGUOUS_TABLE: Code = Code::new(
    "rtdb.plan/ambiguous-table",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const CATALOG_SIZE: Code = Code::new(
    "rtdb.plan/catalog-size",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const COLUMN_NOT_FOUND: Code = Code::new(
    "rtdb.plan/column-not-found",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const DUPLICATE_COLUMN_ID: Code = Code::new(
    "rtdb.plan/duplicate-column-id",
    Kind::Fault(FaultKind::Internal),
);
pub const DUPLICATE_RECORD_FIELD: Code = Code::new(
    "rtdb.plan/duplicate-record-field",
    Kind::Fault(FaultKind::Internal),
);
pub const EFFECT_IN_EXPRESSION: Code = Code::new(
    "rtdb.plan/effect-in-expression",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INSPECTION_BOUND: Code = Code::new(
    "rtdb.plan/inspection-bound",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_RELATION: Code = Code::new(
    "rtdb.plan/invalid-relation",
    Kind::Fault(FaultKind::Internal),
);
pub const INVALID_ROW_COUNT: Code = Code::new(
    "rtdb.plan/invalid-row-count",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MISSING_LOG_BOUNDS: Code = Code::new(
    "rtdb.plan/missing-log-bounds",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MISSING_PARAMETER: Code = Code::new(
    "rtdb.plan/missing-parameter",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const NAME_RESOLUTION: Code = Code::new(
    "rtdb.plan/name-resolution",
    Kind::Fault(FaultKind::Internal),
);
pub const PARAMETER_TYPE: Code = Code::new(
    "rtdb.plan/parameter-type",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PATCH_ENDPOINT: Code = Code::new(
    "rtdb.plan/patch-endpoint",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const QUALIFIER_SIZE: Code = Code::new(
    "rtdb.plan/qualifier-size",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const QUERY_TOO_LARGE: Code = Code::new(
    "rtdb.plan/query-too-large",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const RESERVED_COLUMN: Code = Code::new(
    "rtdb.plan/reserved-column",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SERIALIZATION: Code = Code::new(
    "rtdb.plan/serialization",
    Kind::Fault(FaultKind::Internal),
);
pub const SETTINGS_SIZE: Code = Code::new(
    "rtdb.plan/settings-size",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const TABLE_NOT_FOUND: Code = Code::new(
    "rtdb.plan/table-not-found",
    Kind::NotFound(NotFoundKind::Table),
);
pub const UNBOUND_COLUMN: Code = Code::new(
    "rtdb.plan/unbound-column",
    Kind::Fault(FaultKind::Internal),
);
pub const WINDOW_COLUMN: Code = Code::new(
    "rtdb.plan/window-column",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const WINDOW_OFFSET: Code = Code::new(
    "rtdb.plan/window-offset",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const EXPLAIN_LITERAL: Code = Code::new(
    "rtdb.query/explain-literal",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const EXPLAIN_REGION: Code = Code::new(
    "rtdb.query/explain-region",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const EXPLAIN_SIZE: Code = Code::new(
    "rtdb.query/explain-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const RUNTIME_SCHEMA_SIZE: Code = Code::new(
    "rtdb.query/runtime-schema-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_STATISTIC: Code = Code::new(
    "rtdb.search/invalid-statistic",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SQL_ERROR: Code = Code::new(
    "rtdb.sql/sql-error",
    Kind::Incorrect(IncorrectKind::Invalid),
);
