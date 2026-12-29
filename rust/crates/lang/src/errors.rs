//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Anomaly, Code, FaultKind, IncorrectKind, InterruptedKind, Kind, UnsupportedKind, LimitKind};

/// The refusal of a value that its SQL type cannot hold.
pub(crate) fn overflow() -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::OVERFLOW_ERROR, "data exception - overflow error")
}

#[cfg(feature = "eval")]
pub(crate) fn arithmetic_overflow() -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::OVERFLOW_ERROR, "Arithmetic or size overflow")
}

/// A `DATE_TRUNC` time zone that does not parse.
pub const INVALID_TIMEZONE: Code = Code::new(
    "rtdb.lang/invalid-timezone",
    Kind::Incorrect(IncorrectKind::Invalid),
);

pub const INVALID_TEMPORAL_STRING: Code = Code::new(
    "rtdb.lang/invalid-temporal-string",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNKNOWN_PROCEDURE: Code = Code::new(
    "rtdb.sql/unknown-proc",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNKNOWN_RELATION: Code = Code::new(
    "rtdb.sql/unknown-relation",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const NO_ENTROPY: Code = Code::new(
    "rtdb.eval/no-entropy",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const REGEX_LIMIT: Code = Code::new(
    "rtdb.expr/regex-limit",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const ALLOCATION_OVERFLOW: Code = Code::new(
    "rtdb.lang/allocation-overflow",
    Kind::Fault(FaultKind::Internal),
);
pub const ARITY: Code = Code::new(
    "rtdb.lang/arity",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ARRAY_DIMENSION_ERROR: Code = Code::new(
    "rtdb.lang/array-dimension-error",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ARRAY_ELEMENT_ERROR: Code = Code::new(
    "rtdb.lang/array-element-error",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ATTEMPTING_TO_CAST_INT_TO_MULTI_FIELD_INTERVAL: Code = Code::new(
    "rtdb.lang/attempting-to-cast-int-to-multi-field-interval",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const CANNOT_COMPARE_DIFFERENT_UNIT_INTERVALS: Code = rtdb_value::errors::INTERVAL_UNITS_DIFFER;
pub const CAST_ERROR: Code = Code::new(
    "rtdb.lang/cast-error",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const CATALOG_ID_CLASH: Code = Code::new(
    "rtdb.lang/catalog-id-clash",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const CATALOG_NAME_CLASH: Code = Code::new(
    "rtdb.lang/catalog-name-clash",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const DECIMAL_PRECISION_UNSUPPORTED: Code = Code::new(
    "rtdb.lang/decimal-precision-unsupported",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
/// The library that divides gave a quotient and a rest that are not those of the division.
pub const DECIMAL_DIVISION: Code = Code::new("rtdb.lang/decimal-division", Kind::Fault(FaultKind::Internal));
pub const DIVISION_BY_ZERO: Code = Code::new(
    "rtdb.lang/division-by-zero",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const EFFECT_AS_COMPUTE: Code = Code::new(
    "rtdb.lang/effect-as-compute",
    Kind::Fault(FaultKind::Internal),
);
pub const SET_EQUALITY: Code = Code::new(
    "rtdb.lang/set-equality",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const FUNCTION_TYPE_MISMATCH: Code = rtdb_value::errors::FUNCTION_TYPE_MISMATCH;
pub const FN_ARITY_ERROR: Code = Code::new(
    "xtql/fn-arity-error",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_ARGUMENT: Code = Code::new(
    "rtdb.lang/invalid-argument",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_CAST: Code = Code::new(
    "rtdb.lang/invalid-cast",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_FIELD: Code = Code::new(
    "rtdb.lang/invalid-field",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_FORMAT: Code = Code::new(
    "rtdb.lang/invalid-format",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_INTERVAL: Code = Code::new(
    "rtdb.lang/invalid-interval",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_INTERVAL_STRING: Code = Code::new(
    "rtdb.lang/invalid-interval-string",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const CANNOT_NORMALIZE_INTERVAL_WITH_MONTHS: Code = Code::new(
    "rtdb.lang/cannot-normalize-interval-with-months",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_INTERVAL_FRACTIONAL_PRECISION: Code = Code::new(
    "rtdb.lang/invalid-interval-fractional-precision",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_INTERVAL_PRECISION: Code = Code::new(
    "rtdb.lang/invalid-interval-precision",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const NON_LITERAL_INTERVAL_METADATA: Code = Code::new(
    "rtdb.lang/non-literal-interval-metadata",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_INTERVAL_UNITS: Code = Code::new(
    "rtdb.lang/invalid-interval-units",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_PERIOD: Code = Code::new(
    "rtdb.sql/invalid-period",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const NEGATIVE_SUBSTRING_LENGTH: Code = Code::new(
    "rtdb.lang/negative-substring-length",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNKNOWN_FUNCTION: Code = Code::new(
    "rtdb.lang/unknown-function",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNKNOWN_OVERLOAD: Code = Code::new(
    "rtdb.lang/unknown-overload",
    Kind::Fault(FaultKind::Internal),
);
pub const UNKNOWN_SCALAR: Code = Code::new(
    "rtdb.lang/unknown-scalar",
    Kind::Fault(FaultKind::Internal),
);
/// `current_user` or a function of the search path, in a statement that runs for no account or for no session.
pub const NO_SESSION_VALUE: Code = Code::new(
    "rtdb.lang/no-session-value",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const UNSUPPORTED_SETTING: Code = Code::new(
    "rtdb.lang/unsupported-setting",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNSUPPORTED_CAST: Code = Code::new(
    "rtdb.lang/unsupported-cast",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const UNSUPPORTED_PRECISION: Code = Code::new(
    "rtdb.lang/unsupported-precision",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INCOMPARABLE_MIN_MAX_TYPES: Code = Code::new(
    "rtdb.query-operators/incomparable-min-max-types",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNSUPPORTED_CALL_OPTION: Code = Code::new(
    "rtdb.lang/unsupported",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const INVALID_FLAG: Code = Code::new(
    "rtdb.regex/invalid-flag",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_PATTERN: Code = Code::new(
    "rtdb.regex/invalid-pattern",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_REPLACEMENT: Code = Code::new(
    "rtdb.regex/invalid-replacement",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PATTERN_LIMIT: Code = Code::new(
    "rtdb.regex/pattern-limit",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const UNSUPPORTED_CONSTRUCT: Code = Code::new(
    "rtdb.regex/unsupported-construct",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const REQUIRES_INDEX: Code = Code::new(
    "rtdb.search/requires-index",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNSUPPORTED: Code = Code::new(
    "rtdb.spatial/unsupported",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub use rtdb_value::errors::VECTOR_COMPONENT as COMPONENT;
pub const RANK_BOUND: Code = Code::new(
    "rtdb/rank-bound",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount)),
);
pub const DIMENSIONS: Code = Code::new(
    "rtdb.vector/dimensions",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TYPE: Code = Code::new(
    "rtdb.vector/type",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub use rtdb_value::errors::VECTOR_ZERO_NORM as ZERO_NORM;
pub const CANCELLED: Code = Code::new(
    "rtdb/cancelled",
    Kind::Interrupted(InterruptedKind::Cancelled),
);
pub const INVALID_FRACTIONAL_PRECISION: Code = Code::new(
    "rtdb.lang/invalid-fractional-precision",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_FUNCTION_ARITY: Code = Code::new(
    "rtdb.lang/invalid-function-arity",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNSUPPORTED_MIN_MAX_TYPE: Code = Code::new(
    "rtdb.query-operators/unsupported-min-max-type",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const INVALID_SLEEP_DURATION: Code = Code::new(
    "rtdb.lang/invalid-sleep-duration",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_ESCAPE_SEQUENCE: Code = Code::new(
    "rtdb.lang/invalid-escape-sequence",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const EXPECTED_NUMBER: Code = Code::new(
    "rtdb.query/expected-number",
    Kind::Incorrect(IncorrectKind::Invalid),
);
